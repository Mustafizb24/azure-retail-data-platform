import json
import os
import re
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from openai import AzureOpenAI, BadRequestError

load_dotenv() # Reads Azure_OpenAI from .env with the api key stored

RAW_CSV = Path("data/raw/consumer_electronics_sales_data.csv")
PROMPT_FILE = Path("phase4_mlops/prompts/system_prompt.txt")
OUTPUT_FILE = Path("phase4_mlops/outputs/llm_summary.json")
REQUIRED_KEYS = ["key_findings", "evidence_fields", "recommended_action"]

def load_group_records(category="Smartphones", brand="Samsung", n=10):
    """Step 1: take the first n native rows for one category + brand group."""
    df = pd.read_csv(RAW_CSV)
    group = df[(df["ProductCategory"] == category) &(df["ProductBrand"] == brand)]
    return group.sort_values("ProductID").head(n)

def build_evidence(records):
    """Step 2: compute truthful aggregates from native fields only."""
    cols = ["ProductID", "ProductPrice", "CustomerSatisfaction", "PurchaseIntent"]
    return {
        "group": f"{records['ProductBrand'].iloc[0]} {records['ProductCategory'].iloc[0]}",
        "record_count": len(records),
        "avg_price_usd" : round(records["ProductPrice"].mean(), 2),
        "min_price_usd" : round(records["ProductPrice"].min(), 2),
        "max_price_usd" : round(records["ProductPrice"].max(), 2),
        "avg_satisfaction_1_to_5" : round(records["CustomerSatisfaction"].mean(), 2),
        "purchase_intent_rate": round(records["PurchaseIntent"].mean(), 2),
        "records" : json.loads(records[cols].round(2).to_json(orient="records")),
    }

def build_summary_context(evidence):
    """Step 3: one factual sentence build only from the evidence numbers."""
    return (f"{evidence['record_count']} {evidence['group']} records: "
            f"average price {evidence['avg_price_usd']} USD "
            f"(range {evidence['min_price_usd']}-{evidence['max_price_usd']}), "
            f"average satisfaction {evidence['avg_satisfaction_1_to_5']}/5, "
            f"purchase-intent rate {evidence['purchase_intent_rate']}.")

def build_messages(evidence):
    """Step 4: versioned system prompt + grounded evidence """
    system_prompt = PROMPT_FILE.read_text().strip()
    user_msg = (f"Summary context: {build_summary_context(evidence)}\n\n"
                f"Evidence (JSON): \n{json.dumps(evidence, indent=2)}")
    return [{"role": "system", "content": system_prompt},
            {"role": "user", "content": user_msg}]

def call_model(messages):
    """Step 5: Call the Foundry deployment using environment-based auth."""
    client = AzureOpenAI(
        azure_endpoint=os.environ["AZURE_OPENAI_ENDPOINT"],
        api_key=os.environ["AZURE_OPENAI_API_KEY"],
        api_version="2025-04-01-preview",
    )
    try:
        resp = client.chat.completions.create(
            model = os.getenv("AZURE_OPENAI_DEPLOYMENT", "gpt-4.1-mini"),
            messages = messages,
            response_format={"type": "json_object"},
            temperature=0,
            max_completion_tokens=600,
        )
    except BadRequestError as err:
        if "content_filter" in str(err).lower():
            raise RuntimeError("Request blocked by Azure content filter") from err
        raise
    return resp.choices[0].message.content or ""

def numbers_in(value):
    """Helper: every number that appears anywhere in a JSON-like value."""
    return {float(x) for x in re.findall(r"\d+\.?\d*", json.dumps(value))}


def validate_output(output, evidence):
    """Step 6: custom guardrails - schema, grounding and no invented quotes."""
    errors = []
    if set(output) != set(REQUIRED_KEYS):
        errors.append(f"wrong keys: {sorted(output)}")
    findings = output.get("key_findings")
    if not isinstance(findings, list) or not 2 <= len(findings) <= 4:
        errors.append("key_findings must be a list of 2-4 items")
    allowed_fields = set(evidence) | set(evidence["records"][0])
    for field in output.get("evidence_fields", []):
        if field.split(".")[-1] not in allowed_fields:
            errors.append(f"unknown evidence field: {field}")
    allowed = numbers_in(evidence)
    allowed |= {round(n * 100, 2) for n in allowed}
    for num in numbers_in({k: output.get(k) for k in REQUIRED_KEYS}):
        if num not in allowed:
            errors.append(f"ungrounded number: {num}")
    text = " ".join(output.get("key_findings", [])) + output.get("recommended_action", "")
    if '"' in text:
        errors.append("possible invented quotation")
    return errors


def run(category="Smartphones", brand="Samsung"):
    """Step 7: grounded call -> validate -> save validated JSON."""
    evidence = build_evidence(load_group_records(category, brand))
    output = json.loads(call_model(build_messages(evidence)))
    errors = validate_output(output, evidence)
    if errors:
        raise RuntimeError(f"Model output failed guardrails: {errors}")
    result = {"summary_context": build_summary_context(evidence),
              "model": os.getenv("AZURE_OPENAI_DEPLOYMENT"),
              "output": output}
    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_FILE.write_text(json.dumps(result, indent=2))
    return result


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))