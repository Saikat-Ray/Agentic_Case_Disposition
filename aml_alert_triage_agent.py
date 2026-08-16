"""
AML Alert Triage Agent - LangGraph Implementation
====================================================
Implements the 5-stage AML alert triage flow described in the design doc,
querying directly against the existing alert/transaction RDBMS.

SCHEMA ASSUMPTIONS (adjust column names to match your actual DDL):

  alerts(alert_id, acquirer_id, alert_month, status, disposition,
         disposition_reason, closed_at, escalated_at, ai_disposition_id)
      -- owned and written by the compliance analyst / case-management
      -- UI, not by this agent. `ai_disposition_id` is a manual FK the
      -- analyst sets when they file their decision, pointing back at the
      -- ai_alert_disposition row they reviewed.

  alert_transaction_details(id, alert_id, issuer_id, transaction_id,
                             amount, txn_date)

  all_acquirer_transaction(acquirer_id, issuer_id, txn_month,
                            txn_count, txn_amount)
      -- accumulated, grouped by issuer, per month

  clients(client_id, client_type ['issuer'|'acquirer'], name,
          risk_rating ['low'|'moderate'|'high'], country_code, mcc_code)

  country(country_code, country_name, risk_rating ['low'|'moderate'|'high'])

  ai_alert_disposition(              -- NEW: the agent's own workspace/record
      ai_disposition_id BIGSERIAL PRIMARY KEY,
      alert_id            VARCHAR REFERENCES alerts(alert_id),
      ai_alert_disposition JSONB NOT NULL,   -- full analysis: stage1-4 evidence,
                                              -- fp_check verdict, draft SAR text
      ai_recommended_disposition VARCHAR(30),-- 'false_positive' | 'escalate_sar'
      ai_confidence        NUMERIC(4,3),
      created_at           TIMESTAMPTZ DEFAULT now(),
      reviewed_by          VARCHAR,          -- analyst id, set at human review
      reviewed_at          TIMESTAMPTZ,
      analyst_decision     VARCHAR(30),      -- 'confirm_false_positive' |
                                              -- 'confirm_escalate' | 'override_escalate'
      analyst_notes        TEXT,
      final_sar_narrative  TEXT              -- populated at Stage 5 if escalated
  )

RESPONSIBILITY SPLIT (important):
  - The agent NEVER writes to `alerts`, at any stage. Stages 1-4 gather
    evidence and the LLM verdict, then the agent's own conclusion is
    written as ONE row in `ai_alert_disposition` -- this is the agent's
    full "workings", not a final decision.
  - The compliance analyst reviews that row (via a review UI reading
    `ai_alert_disposition`) and submits a decision, which the graph
    records back onto the SAME row (reviewed_by/reviewed_at/
    analyst_decision/notes). If escalating, the agent also fills in
    `final_sar_narrative` on that row as its last act.
  - The graph's job ends there. The analyst is responsible for reading
    the finalized `ai_alert_disposition` row and updating `alerts`
    (status, disposition, disposition_reason, ai_disposition_id, etc.)
    themselves, through their own case-management tooling -- the agent
    does not perform that write on their behalf.

There is no seasonal-events table in the given schema, so Stage 4 uses a
small static lookup (KNOWN_EVENTS). Recommend replacing this with a real
`seasonal_events(month, mcc_code, region, event_name, expected_uplift_pct)`
table so this becomes data-driven instead of hardcoded.
"""

import json
import os
from datetime import date
from typing import TypedDict, Optional, Literal

import psycopg2
import psycopg2.extras
from pydantic import BaseModel, Field

from langgraph.graph import StateGraph, START, END
from langgraph.types import interrupt, Command
from langgraph.checkpoint.postgres import PostgresSaver
from langchain_anthropic import ChatAnthropic

# ---------------------------------------------------------------------------
# DB LAYER
# ---------------------------------------------------------------------------

DB_DSN = os.environ["AML_DB_DSN"]


def run_query(sql: str, params: tuple | dict = ()) -> list[dict]:
    with psycopg2.connect(DB_DSN) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()] if cur.description else []


def run_write(sql: str, params: tuple | dict = ()) -> None:
    with psycopg2.connect(DB_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
        conn.commit()


# ---------------------------------------------------------------------------
# STATE SCHEMA
# ---------------------------------------------------------------------------

class TxnSummary(TypedDict):
    current_month_amount: float
    current_month_count: int
    baseline_avg_amount: float
    mom_change_pct: float
    threshold_breached: bool


class RiskProfile(TypedDict):
    client_id: str
    name: str
    risk_rating: str
    country_code: str
    country_name: str
    country_risk_rating: str
    mcc_code: Optional[str]


class CounterpartySummary(TypedDict):
    total_issuers: int
    cross_border_issuers: int
    cross_border_pct: float
    high_risk_issuers: int
    moderate_risk_issuers: int
    low_risk_issuers: int
    issuer_detail: list[dict]


class FPCheckResult(BaseModel):
    is_false_positive: bool = Field(
        description="Whether the spike is plausibly explained by a legitimate event"
    )
    confidence: float = Field(ge=0, le=1)
    matched_events: list[str] = Field(default_factory=list)
    reasoning: str = Field(description="2-4 sentences citing specific evidence, not just event presence")


class AlertState(TypedDict, total=False):
    alert_id: str
    acquirer_id: str
    alert_month: date

    txn_summary: TxnSummary
    merchant_profile: RiskProfile
    counterparty_summary: CounterpartySummary
    fp_check: dict  # serialized FPCheckResult
    ai_disposition_id: int  # PK of the persisted row in ai_alert_disposition

    analyst_decision: Literal["confirm_false_positive", "confirm_escalate", "override_escalate"]
    analyst_notes: str

    sar_draft: str
    final_disposition: str
    evidence_log: list[str]


# ---------------------------------------------------------------------------
# STAGE 1 — Pattern Recognition & Anomaly Detection
# ---------------------------------------------------------------------------

def stage1_anomaly_detection(state: AlertState) -> dict:
    """
    Pulls the transaction evidence that will be cited in the SAR narrative.
    NOTE: this is evidence-gathering only, not a decision gate. Alerts are
    created upstream by a deterministic rule engine at ingestion time --
    by the time this agent runs, the $10k/100% MoM breach has already been
    confirmed (that's *why* the alert exists). `threshold_breached` is kept
    on the record for the audit trail / SAR narrative, not to branch on.
    """
    acquirer_id = state["acquirer_id"]
    month = state["alert_month"]

    rows = run_query(
        """
        SELECT
            SUM(CASE WHEN txn_month = %(month)s THEN txn_amount ELSE 0 END) AS current_amount,
            SUM(CASE WHEN txn_month = %(month)s THEN txn_count ELSE 0 END)  AS current_count,
            AVG(CASE WHEN txn_month < %(month)s
                      AND txn_month >= (%(month)s::date - INTERVAL '6 months')
                     THEN txn_amount END) AS baseline_avg
        FROM all_acquirer_transaction
        WHERE acquirer_id = %(acquirer_id)s
        """,
        {"month": month, "acquirer_id": acquirer_id},
    )
    row = rows[0]
    current = float(row["current_amount"] or 0)
    baseline = float(row["baseline_avg"] or 0)
    mom = ((current - baseline) / baseline * 100) if baseline > 0 else float("inf")

    summary: TxnSummary = {
        "current_month_amount": current,
        "current_month_count": int(row["current_count"] or 0),
        "baseline_avg_amount": baseline,
        "mom_change_pct": mom,
        "threshold_breached": current > 10_000 and mom > 100,
    }

    log = state.get("evidence_log", []) + [
        f"Stage1: current=${current:,.2f} baseline=${baseline:,.2f} MoM={mom:.1f}% "
        f"(breach already confirmed upstream by rule engine at alert creation)"
    ]
    return {"txn_summary": summary, "evidence_log": log}




# ---------------------------------------------------------------------------
# STAGE 2 — Customer Due Diligence (CDD) Profile Lookup
# ---------------------------------------------------------------------------

def stage2_cdd_lookup(state: AlertState) -> dict:
    rows = run_query(
        """
        SELECT c.client_id, c.name, c.risk_rating, c.mcc_code,
               c.country_code, co.country_name, co.risk_rating AS country_risk_rating
        FROM clients c
        JOIN country co ON co.country_code = c.country_code
        WHERE c.client_id = %s AND c.client_type = 'acquirer'
        """,
        (state["acquirer_id"],),
    )
    profile = rows[0]
    log = state["evidence_log"] + [
        f"Stage2: merchant risk={profile['risk_rating']} "
        f"country={profile['country_name']} ({profile['country_risk_rating']})"
    ]
    return {"merchant_profile": profile, "evidence_log": log}


# ---------------------------------------------------------------------------
# STAGE 3 — Counterparty (Issuer) Risk Assessment
# ---------------------------------------------------------------------------

def stage3_counterparty_assessment(state: AlertState) -> dict:
    acquirer_id = state["acquirer_id"]
    month = state["alert_month"]
    merchant_country = state["merchant_profile"]["country_code"]

    rows = run_query(
        """
        SELECT ci.client_id AS issuer_id, ci.name, ci.risk_rating, ci.country_code,
               aat.txn_amount, aat.txn_count
        FROM all_acquirer_transaction aat
        JOIN clients ci ON ci.client_id = aat.issuer_id AND ci.client_type = 'issuer'
        WHERE aat.acquirer_id = %s AND aat.txn_month = %s
        """,
        (acquirer_id, month),
    )

    total = len(rows)
    cross_border = sum(1 for r in rows if r["country_code"] != merchant_country)
    high_risk = sum(1 for r in rows if r["risk_rating"] == "high")
    moderate_risk = sum(1 for r in rows if r["risk_rating"] == "moderate")
    low_risk = sum(1 for r in rows if r["risk_rating"] == "low")

    summary: CounterpartySummary = {
        "total_issuers": total,
        "cross_border_issuers": cross_border,
        "cross_border_pct": (cross_border / total * 100) if total else 0,
        "high_risk_issuers": high_risk,
        "moderate_risk_issuers": moderate_risk,
        "low_risk_issuers": low_risk,
        "issuer_detail": rows,
    }

    log = state["evidence_log"] + [
        f"Stage3: {total} issuers, {summary['cross_border_pct']:.0f}% cross-border, "
        f"risk mix: {high_risk} high / {moderate_risk} moderate / {low_risk} low"
    ]
    return {"counterparty_summary": summary, "evidence_log": log}


# ---------------------------------------------------------------------------
# STAGE 4a — False Positive Mitigation Check (LLM reasoning)
# ---------------------------------------------------------------------------

# NOTE: replace with a real seasonal_events table query once available.
KNOWN_EVENTS = {
    11: [{"name": "Black Friday / Cyber Monday", "expected_uplift_pct": 150,
          "mcc_codes": ["5944", "5732", "5999"]}],
    12: [{"name": "Christmas / Holiday season", "expected_uplift_pct": 120,
          "mcc_codes": ["5944", "5732", "5999"]}],
}


def check_explanatory_events(month: date, mcc_code: Optional[str]) -> list[dict]:
    events = KNOWN_EVENTS.get(month.month, [])
    return [e for e in events if mcc_code in e.get("mcc_codes", [])]


llm = ChatAnthropic(model="claude-sonnet-4-6", temperature=0)
structured_llm = llm.with_structured_output(FPCheckResult)

FP_CHECK_PROMPT = """You are an AML alert triage assistant. Reason ONLY over the
structured evidence provided below -- never invent facts not present here.

TRANSACTION ANOMALY:
{txn_summary}

MERCHANT PROFILE:
{merchant_profile}

COUNTERPARTY RISK BREAKDOWN:
{counterparty_summary}

MATCHED EXPLANATORY EVENTS (from calendar lookup):
{matched_events}

Decide whether the transaction spike is plausibly explained by a legitimate
business event. Consider:
- Does the event timing align with the spike?
- Is the magnitude of the spike consistent with the event's typical uplift
  for this merchant category (compare against expected_uplift_pct if given)?
- Does the counterparty risk/concentration pattern support or undercut a
  "legitimate demand" explanation (e.g. an unusual concentration of new or
  higher-risk issuers would undercut it even during a known sales event)?

Do NOT mark this a false positive solely because an event exists in the same
month -- magnitude plausibility and counterparty pattern must also line up.
"""


def stage4_fp_llm_check(state: AlertState) -> dict:
    mcc = state["merchant_profile"].get("mcc_code")
    events = check_explanatory_events(state["alert_month"], mcc)

    prompt = FP_CHECK_PROMPT.format(
        txn_summary=state["txn_summary"],
        merchant_profile=state["merchant_profile"],
        counterparty_summary=state["counterparty_summary"],
        matched_events=events or "None",
    )
    result: FPCheckResult = structured_llm.invoke(prompt)

    log = state["evidence_log"] + [
        f"Stage4a (LLM): is_false_positive={result.is_false_positive} "
        f"confidence={result.confidence:.2f} - {result.reasoning}"
    ]
    return {"fp_check": result.model_dump(), "evidence_log": log}


# ---------------------------------------------------------------------------
# STAGE 4b — Persist the agent's own analysis + disposition
# ---------------------------------------------------------------------------
# This is the agent's terminal write of its own conclusion. It does NOT
# touch `alerts` -- it records the full evidence trail plus a recommended
# disposition in `ai_alert_disposition`, which is what the analyst reviews.

def stage4b_persist_ai_disposition(state: AlertState) -> dict:
    fp = state["fp_check"]

    analysis_payload = {
        "txn_summary": state["txn_summary"],
        "merchant_profile": state["merchant_profile"],
        "counterparty_summary": state["counterparty_summary"],
        "fp_check": fp,
        "evidence_log": state["evidence_log"],
        "draft_sar_narrative": build_sar_narrative_draft(state),
    }
    recommended = "false_positive" if fp["is_false_positive"] else "escalate_sar"

    rows = run_query(
        """
        INSERT INTO ai_alert_disposition
            (alert_id, ai_alert_disposition, ai_recommended_disposition, ai_confidence)
        VALUES (%s, %s, %s, %s)
        RETURNING ai_disposition_id
        """,
        (state["alert_id"], json.dumps(analysis_payload), recommended, fp["confidence"]),
    )
    ai_disposition_id = rows[0]["ai_disposition_id"]

    log = state["evidence_log"] + [
        f"Stage4b: AI disposition persisted (ai_disposition_id={ai_disposition_id}, "
        f"recommended={recommended}, confidence={fp['confidence']:.2f})"
    ]
    return {"ai_disposition_id": ai_disposition_id, "evidence_log": log}


# ---------------------------------------------------------------------------
# STAGE 4c — Human-in-the-Loop: Compliance Analyst Review (REQUIRED)
# ---------------------------------------------------------------------------

def stage4_human_review(state: AlertState) -> Command:
    """
    Pauses the graph and points a compliance analyst UI at the persisted
    `ai_alert_disposition` row (ai_disposition_id) for this alert -- that
    row already contains the full evidence bundle and the LLM's verdict,
    so the analyst reviews it there rather than re-reading raw state here.
    The graph does not proceed past this point without an explicit
    analyst decision.

    Resume with:
        app.invoke(
            Command(resume={
                "analyst_id": "...",
                "decision": "confirm_false_positive" | "confirm_escalate" | "override_escalate",
                "notes": "...",
            }),
            config={"configurable": {"thread_id": alert_id}},
        )
    """
    decision = interrupt(
        {
            "alert_id": state["alert_id"],
            "ai_disposition_id": state["ai_disposition_id"],
            "instructions": (
                "Open ai_alert_disposition WHERE ai_disposition_id = "
                f"{state['ai_disposition_id']} to review the agent's full "
                "analysis (evidence, fp_check verdict, draft SAR text). "
                "Respond with: {'analyst_id': str, "
                "'decision': 'confirm_false_positive' | 'confirm_escalate' "
                "| 'override_escalate', 'notes': '<free text>'}"
            ),
        }
    )

    # Record the human decision onto the SAME ai_alert_disposition row --
    # this is the append-only link between the agent's conclusion and the
    # analyst's ruling on it, before anything is written to `alerts`.
    run_write(
        """
        UPDATE ai_alert_disposition
        SET reviewed_by = %s, reviewed_at = now(),
            analyst_decision = %s, analyst_notes = %s
        WHERE ai_disposition_id = %s
        """,
        (
            decision.get("analyst_id"),
            decision["decision"],
            decision.get("notes", ""),
            state["ai_disposition_id"],
        ),
    )

    log = state["evidence_log"] + [
        f"Stage4c (Human): analyst={decision.get('analyst_id')} "
        f"decision={decision['decision']} - {decision.get('notes', '')}"
    ]

    return Command(
        update={
            "analyst_decision": decision["decision"],
            "analyst_notes": decision.get("notes", ""),
            "evidence_log": log,
        },
        goto="stage5_finalize_ai_record",
    )


# ---------------------------------------------------------------------------
# STAGE 5 — SAR Narrative Synthesis (agent's side ends here)
# ---------------------------------------------------------------------------
# IMPORTANT: the agent does NOT write to `alerts`. Once the analyst's
# decision is recorded (stage4_human_review already wrote reviewed_by/
# analyst_decision/analyst_notes onto ai_alert_disposition), this stage
# only finishes the AI-owned record -- generating the final SAR narrative
# text if the analyst chose to escalate, and storing it back on the same
# ai_alert_disposition row. The compliance analyst is responsible for
# reading that row and updating `alerts` (status, disposition, etc.)
# themselves through their own review tooling.

def _sar_body_sections(state: AlertState) -> str:
    """Sections 1-3, common to both the AI's draft and the final SAR text."""
    t, m, c = state["txn_summary"], state["merchant_profile"], state["counterparty_summary"]
    return f"""1. SUBJECT
   Acquirer/Merchant: {m['name']} (ID: {m['client_id']})
   MCC: {m.get('mcc_code', 'N/A')}
   Country: {m['country_name']} (Risk: {m['country_risk_rating']})
   Merchant Risk Rating: {m['risk_rating']}

2. ACTIVITY SUMMARY
   Current month transaction value: ${t['current_month_amount']:,.2f}
   6-month baseline average: ${t['baseline_avg_amount']:,.2f}
   Month-over-month change: {t['mom_change_pct']:.1f}%
   Threshold breach: >$10,000 monthly volume AND >100% MoM spike -- CONFIRMED

3. COUNTERPARTY ANALYSIS
   Total distinct issuers: {c['total_issuers']}
   Cross-border issuers: {c['cross_border_issuers']} ({c['cross_border_pct']:.1f}%)
   Issuer risk distribution: {c['high_risk_issuers']} high / {c['moderate_risk_issuers']} moderate / {c['low_risk_issuers']} low"""


def build_sar_narrative_draft(state: AlertState) -> str:
    """
    Stage 4b: the agent's own draft, written into ai_alert_disposition
    before any human has weighed in. No analyst fields exist yet.
    """
    fp = state["fp_check"]
    return f"""
SUSPICIOUS ACTIVITY REPORT - AI DRAFT (Pending Compliance Analyst Review)
Alert ID: {state['alert_id']}
Generated: {date.today().isoformat()}

{_sar_body_sections(state)}

4. MITIGATING FACTORS CONSIDERED (AI ASSESSMENT)
   Automated false-positive assessment: {'FALSE POSITIVE SUGGESTED' if fp['is_false_positive'] else 'NOT SUPPORTED'} (confidence: {fp['confidence']:.0%})
   Reasoning: {fp['reasoning']}
   Matched seasonal events: {', '.join(fp['matched_events']) or 'None'}

5. EVIDENCE LOG (full audit trail)
{chr(10).join('   - ' + e for e in state['evidence_log'])}

*** This is an unreviewed AI draft. It is not a final disposition and must
    not be treated as one until a compliance analyst has ruled on it. ***
""".strip()


def build_sar_narrative_final(state: AlertState) -> str:
    """
    Stage 5: the final SAR text, generated only after the analyst decision
    is recorded, referencing the ai_alert_disposition row it was built from.
    """
    fp = state["fp_check"]
    return f"""
SUSPICIOUS ACTIVITY REPORT - DRAFT (Requires Compliance Officer Sign-off)
Alert ID: {state['alert_id']}
AI Disposition Record: ai_alert_disposition.ai_disposition_id = {state['ai_disposition_id']}
Generated: {date.today().isoformat()}

{_sar_body_sections(state)}

4. MITIGATING FACTORS CONSIDERED
   Automated false-positive assessment: {'FALSE POSITIVE SUGGESTED' if fp['is_false_positive'] else 'NOT SUPPORTED'} (confidence: {fp['confidence']:.0%})
   Reasoning: {fp['reasoning']}
   Matched seasonal events: {', '.join(fp['matched_events']) or 'None'}
   Compliance analyst decision: {state['analyst_decision']}
   Analyst notes: {state.get('analyst_notes', 'N/A')}

5. BASIS FOR ESCALATION
   Escalated for formal SAR review based on combined transaction, CDD, and
   counterparty evidence, per compliance analyst determination recorded on
   ai_alert_disposition.ai_disposition_id = {state['ai_disposition_id']}.

6. EVIDENCE LOG (full audit trail)
{chr(10).join('   - ' + e for e in state['evidence_log'])}
""".strip()


def stage5_finalize_ai_record(state: AlertState) -> dict:
    decision = state["analyst_decision"]
    ai_disposition_id = state["ai_disposition_id"]

    if decision == "confirm_false_positive":
        # reviewed_by / analyst_decision / analyst_notes were already written
        # onto ai_alert_disposition in stage4_human_review -- nothing further
        # for the agent to do. The analyst updates `alerts` themselves.
        return {"final_disposition": "ai_record_closed_as_false_positive"}

    # decision in {"confirm_escalate", "override_escalate"}
    sar_draft = build_sar_narrative_final(state)
    run_write(
        """
        UPDATE ai_alert_disposition
        SET final_sar_narrative = %s
        WHERE ai_disposition_id = %s
        """,
        (sar_draft, ai_disposition_id),
    )
    return {"final_disposition": "ai_record_escalated_pending_analyst_filing", "sar_draft": sar_draft}


# ---------------------------------------------------------------------------
# GRAPH ASSEMBLY
# ---------------------------------------------------------------------------

graph = StateGraph(AlertState)

graph.add_node("stage1_anomaly_detection", stage1_anomaly_detection)
graph.add_node("stage2_cdd_lookup", stage2_cdd_lookup)
graph.add_node("stage3_counterparty_assessment", stage3_counterparty_assessment)
graph.add_node("stage4_fp_llm_check", stage4_fp_llm_check)
graph.add_node("stage4b_persist_ai_disposition", stage4b_persist_ai_disposition)
graph.add_node("stage4_human_review", stage4_human_review)
graph.add_node("stage5_finalize_ai_record", stage5_finalize_ai_record)

# Linear chain -- no branching at Stage 1. The alert only exists because
# the deterministic rule engine upstream already confirmed the breach at
# ingestion time, so there is nothing to gate on here.
graph.add_edge(START, "stage1_anomaly_detection")
graph.add_edge("stage1_anomaly_detection", "stage2_cdd_lookup")
graph.add_edge("stage2_cdd_lookup", "stage3_counterparty_assessment")
graph.add_edge("stage3_counterparty_assessment", "stage4_fp_llm_check")
graph.add_edge("stage4_fp_llm_check", "stage4b_persist_ai_disposition")
graph.add_edge("stage4b_persist_ai_disposition", "stage4_human_review")
# stage4_human_review returns a Command(goto=...) itself, so no static
# outbound edge is declared for it.
graph.add_edge("stage5_finalize_ai_record", END)

# Durable checkpointer is required here: the human-in-the-loop interrupt
# may sit unresolved for hours or days while a compliance analyst reviews
# it, and an in-memory checkpointer would lose that paused state on
# process restart.
checkpointer = PostgresSaver.from_conn_string(DB_DSN)
checkpointer.setup()
app = graph.compile(checkpointer=checkpointer)


# ---------------------------------------------------------------------------
# USAGE
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    alert_id = "ALERT-2026-000123"
    config = {"configurable": {"thread_id": alert_id}}

    # 1. Kick off the graph when the alert is created. It runs stages 1-4b
    #    automatically (writing a full analysis row to ai_alert_disposition)
    #    and then PAUSES at stage4_human_review.
    result = app.invoke(
        {
            "alert_id": alert_id,
            "acquirer_id": "ACQ-4471",
            "alert_month": date(2025, 12, 1),
            "evidence_log": [],
        },
        config=config,
    )
    # At this point a row already exists in ai_alert_disposition with the
    # agent's full analysis -- the interrupt payload just tells the UI
    # which ai_disposition_id to pull up for review.
    print("Paused for compliance review:", result.get("__interrupt__"))

    # 2. Compliance UI reads that ai_alert_disposition row, an analyst
    #    reviews it, and submits a decision. Resume the SAME thread:
    final = app.invoke(
        Command(
            resume={
                "analyst_id": "jdoe",
                "decision": "confirm_escalate",
                "notes": "Spike concentrated in 3 newly onboarded issuers despite "
                         "Christmas timing; escalating for manual review.",
            }
        ),
        config=config,
    )
    print("Agent's record finalized:", final["final_disposition"])
    # The agent's job is now done. The analyst separately opens the
    # ai_alert_disposition row (ai_disposition_id above) in their own
    # case-management UI and updates `alerts` themselves -- this script
    # does not perform that write.
