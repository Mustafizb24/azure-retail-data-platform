import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase4_mlops"))
import llm_inference as llm

# Small fake dataset, so CI never needs the real CSV or an API key
FAKE_ROWS = pd.DataFrame({
    "ProductID": [1, 2],
    "ProductCategory": ["Smartphones", "Smartphones"],
    "ProductBrand": ["Samsung", "Samsung"],
    "ProductPrice": [100.0, 300.0],
    "CustomerSatisfaction": [2, 4],
    "PurchaseIntent": [0, 1],
})
EVIDENCE = llm.build_evidence(FAKE_ROWS)
GOOD = {
    "key_findings": ["Average price is 200.0 USD.", "Purchase intent rate is 0.5."],
    "evidence_fields": ["avg_price_usd", "purchase_intent_rate"],
    "recommended_action": "Review pricing for the Samsung Smartphones group.",
}


def test_prompt_file_has_grounding_rules():
    text = llm.PROMPT_FILE.read_text().lower()
    assert "only" in text and "invent" in text and "json" in text
    for key in llm.REQUIRED_KEYS:
        assert key in text


def test_valid_output_passes():
    assert llm.validate_output(GOOD, EVIDENCE) == []


def test_missing_key_fails():
    bad = {k: v for k, v in GOOD.items() if k != "recommended_action"}
    assert any("wrong keys" in e for e in llm.validate_output(bad, EVIDENCE))


def test_invented_number_fails():
    bad = dict(GOOD, key_findings=["20% of customers complained.", "Price is 200.0 USD."])
    assert any("ungrounded number" in e for e in llm.validate_output(bad, EVIDENCE))


def test_invented_quote_fails():
    bad = dict(GOOD, key_findings=['A customer said "terrible phone".', "Price is 200.0 USD."])
    assert any("quotation" in e for e in llm.validate_output(bad, EVIDENCE))


def test_mocked_model_response_end_to_end(monkeypatch, tmp_path):
    monkeypatch.setattr(llm, "load_group_records", lambda *args: FAKE_ROWS)
    monkeypatch.setattr(llm, "call_model", lambda messages: json.dumps(GOOD))
    monkeypatch.setattr(llm, "OUTPUT_FILE", tmp_path / "out.json")
    assert llm.run()["output"] == GOOD