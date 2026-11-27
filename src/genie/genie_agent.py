#!/usr/bin/env python3
"""
Create/update the 'Voltwave Renewals' Genie Agent over the governed gold tables, then ask it the
benchmark questions through the Conversation API and print question -> SQL -> answer rows
(committed as run_evidence/06_genie_agent.log).

Usage: python3 src/genie/genie_agent.py [--profile fevm-im-1]
"""
import argparse
import json
import os
import time
import uuid

from databricks.sdk import WorkspaceClient

p = argparse.ArgumentParser()
p.add_argument("--profile", default="fevm-im-1")
p.add_argument("--catalog", default="fevm_im_1_catalog")
p.add_argument("--warehouse", default="2ca20f0457dab6ab")
args = p.parse_args()
w = WorkspaceClient(profile=args.profile)
G = f"{args.catalog}.voltwave_gold"
STATE = os.path.join(os.path.dirname(__file__), "genie_space_id.txt")


def hid(n):  # deterministic sorted ids
    return f"{n:032x}"


QUESTIONS = [
    "Which regions have the most high-risk leases ending in the next 90 days?",
    "What share of at-risk lessees are not on the smart EV tariff?",
    "Average public charging spend for churned vs renewed historical leases",
    "How much annual lease revenue is at risk from high and critical leases ending in the next 180 days?",
    "What are the most common complaint reasons among customers with a negative support chat?",
]
space = {
    "version": 2,
    "config": {"sample_questions": [{"id": hid(i + 1), "question": [q]} for i, q in enumerate(QUESTIONS[:4])]},
    "data_sources": {"tables": sorted([
        {"identifier": f"{G}.charging_daily"},
        {"identifier": f"{G}.customer_360"},
        {"identifier": f"{G}.lease_features"},
        {"identifier": f"{G}.renewal_risk_scores",
         "column_configs": [{"column_name": "next_best_action", "enable_entity_matching": True, "enable_format_assistance": True},
                            {"column_name": "risk_band", "enable_entity_matching": True, "enable_format_assistance": True}]},
        {"identifier": f"{G}.retention_offers"},
    ], key=lambda t: t["identifier"])},
    "instructions": {
        "text_instructions": [{"id": hid(100), "content": [
            "Voltwave Energy & EV Leasing is a fictional UK company; all data is synthetic.",
            "Renewal risk questions: use renewal_risk_scores (one row per ACTIVE lease). risk_score = probability the customer does NOT renew. "
            "'at-risk' or 'high risk' means risk_band IN ('high','critical').",
            "Historical churn questions: use lease_features WHERE status = 'ended'; label_churned = 1 means the lease was not renewed.",
            "Annual lease revenue = monthly_cost_gbp * 12. Money is in GBP.",
            "Smart EV tariff = on_smart_ev_tariff = true (tariff_code 'voltwave_ev_smart').",
            "Charging trends by day/region: use charging_daily. Customer profile questions: use customer_360.",
            "Gen AI drafted messages are in retention_offers (draft_message).",
        ]}],
        "example_question_sqls": [
            {"id": hid(200), "question": ["Which regions have the most high-risk leases ending in the next 90 days?"],
             "sql": [f"SELECT region, count(*) AS high_risk_leases FROM {G}.renewal_risk_scores "
                     "WHERE risk_band IN ('high','critical') AND days_to_lease_end BETWEEN 0 AND 90 GROUP BY region ORDER BY 2 DESC"]},
            {"id": hid(201), "question": ["Churn rate by smart EV tariff status for historical leases"],
             "sql": [f"SELECT on_smart_ev_tariff, round(avg(label_churned), 3) AS churn_rate, count(*) AS leases "
                     f"FROM {G}.lease_features WHERE status = 'ended' GROUP BY on_smart_ev_tariff"]},
        ],
        "join_specs": [{"id": hid(300),
                        "left": {"identifier": f"{G}.renewal_risk_scores", "alias": "renewal_risk_scores"},
                        "right": {"identifier": f"{G}.retention_offers", "alias": "retention_offers"},
                        "sql": ["`renewal_risk_scores`.`lease_id` = `retention_offers`.`lease_id`",
                                "--rt=FROM_RELATIONSHIP_TYPE_ONE_TO_ONE--"]}],
    },
    "benchmarks": {"questions": [
        {"id": hid(400), "question": [QUESTIONS[1]], "answer": [{"format": "SQL", "content": [
            f"SELECT round(avg(CASE WHEN on_smart_ev_tariff THEN 0 ELSE 1 END), 3) FROM {G}.renewal_risk_scores WHERE risk_band IN ('high','critical')"]}]},
        {"id": hid(401), "question": [QUESTIONS[3]], "answer": [{"format": "SQL", "content": [
            f"SELECT round(sum(monthly_cost_gbp * 12)) FROM {G}.renewal_risk_scores WHERE risk_band IN ('high','critical') AND days_to_lease_end BETWEEN 0 AND 180"]}]},
    ]},
}
payload = {"title": "Voltwave Renewals (synthetic)", "warehouse_id": args.warehouse,
           "description": "Ask about lease renewal risk, churn drivers, charging behaviour and AI retention offers. Synthetic data.",
           "serialized_space": json.dumps(space)}

space_id = open(STATE).read().strip() if os.path.exists(STATE) else None
if space_id:
    w.api_client.do("PATCH", f"/api/2.0/genie/spaces/{space_id}", body=payload)
    print(f"Updated Genie Agent {space_id}")
else:
    me = w.current_user.me().user_name
    payload["parent_path"] = f"/Workspace/Users/{me}"
    space_id = w.api_client.do("POST", "/api/2.0/genie/spaces", body=payload)["space_id"]
    open(STATE, "w").write(space_id)
    print(f"Created Genie Agent {space_id}")
print(f"URL: {w.config.host}/genie/rooms/{space_id}")

print("\n=== GENIE CONVERSATION API - BENCHMARK QUESTIONS ===")
for qtext in QUESTIONS:
    t0 = time.time()
    msg = w.genie.start_conversation_and_wait(space_id=space_id, content=qtext)
    print(f"\nQ: {qtext}\n   status={msg.status.value if msg.status else None} ({time.time() - t0:.0f}s)")
    for att in msg.attachments or []:
        if att.text and att.text.content:
            print("   A:", att.text.content.strip()[:600])
        if att.query:
            print("   SQL:", " ".join(att.query.query.split())[:600])
            res = w.genie.get_message_attachment_query_result(space_id, msg.conversation_id, msg.id, att.attachment_id)
            sr = res.statement_response
            cols = [c.name for c in sr.manifest.schema.columns]
            print("   RESULT:", cols)
            for row in (sr.result.data_array or [])[:8]:
                print("          ", row)
