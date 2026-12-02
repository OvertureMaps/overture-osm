"""Pin the name vandalism prompts and SQL builders to the text the DAG runs today.

The downstream Airflow DAG sends these strings to Bedrock and Athena/Trino, so
any edit, including whitespace, must fail a test and be a deliberate change.
"""

import hashlib

from overture_osm.name_vandalism import (
    LANGUAGE_DETECTION_PROMPT,
    SYSTEM_PROMPT,
    get_json_parse_expression,
    get_language_detection_ctes,
    get_raw_inference_cte,
)


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def test_system_prompt_is_unchanged():
    assert len(SYSTEM_PROMPT) == 1523
    assert (
        _sha256(SYSTEM_PROMPT)
        == "cf1f48e2aab8240723d7d8afcb37641c0660132d4ce69bfa01788101314810f3"
    )
    assert SYSTEM_PROMPT.startswith("\nYou are a senior map QA analyst")
    assert SYSTEM_PROMPT.endswith(
        "- You SHOULD NOT include any other text in the response.\n"
    )


def test_language_detection_prompt_is_unchanged():
    assert len(LANGUAGE_DETECTION_PROMPT) == 2538
    assert (
        _sha256(LANGUAGE_DETECTION_PROMPT)
        == "c0a078736a2fb6809febe95ea0c2016a515e39c109514a181f9413955a8c8271"
    )
    assert LANGUAGE_DETECTION_PROMPT.startswith("\nYou are a localization expert.")
    assert LANGUAGE_DETECTION_PROMPT.endswith(
        '{"language": "<ISO 639-1 code>", "confidence": <0.0-1.0>, "english_compatible": <true/false>}\n'
    )


def test_get_raw_inference_cte_without_ds():
    assert (
        get_raw_inference_cte("db.tbl")
        == """
        raw as (
            SELECT
                COALESCE(
                    modelinput.prompt,
                    CASE
                        WHEN modelinput.messages IS NOT NULL
                        THEN ARRAY_JOIN(TRANSFORM(modelinput.messages, x -> x.content), ' ')
                        ELSE NULL
                    END
                ) AS prompt,
                COALESCE(modeloutput.generation, modeloutput.choices[1].message.content) AS generation
            FROM db.tbl
        )
    """
    )


def test_get_raw_inference_cte_with_ds_adds_partition_filter():
    with_ds = get_raw_inference_cte("db.tbl", "2025-01-02")

    assert with_ds == get_raw_inference_cte("db.tbl").replace(
        "FROM db.tbl\n", "FROM db.tbl\n            WHERE ds = '2025-01-02'\n"
    )


def test_get_json_parse_expression():
    assert (
        get_json_parse_expression()
        == "\n        try(json_parse(replace(generation, '\\n', '')))\n    "
    )


def test_get_language_detection_ctes_is_unchanged():
    ctes = get_language_detection_ctes()

    assert (
        _sha256(ctes)
        == "297e511df5c2ba76f35ff9148c296d834dd928c3021008ebf4849231bf857432"
    )
    assert get_json_parse_expression() in ctes
    assert "regexp_extract(prompt, '[nwr]\\d+') as id" in ctes
    assert "{{" not in ctes
