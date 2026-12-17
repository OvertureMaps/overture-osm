"""Prompts and SQL builders for the OSM name vandalism check.

Moved verbatim from the Airflow DAG module so the strings the Athena/Trino
queries run on live in one tested place.
"""

SYSTEM_PROMPT = """
You are a senior map QA analyst, tasked with reviewing name changes to prevent offensive content from being shown to end users.
These name changes are crowd-sourced from OpenStreetMap and could contain:
- Profanity (e.g., expletives, cursing, or offensive language)
- Vulgarity (e.g., sexual, offensive, or inappropriate language)
- Vandalism (e.g., modifying well-known names or adding fictional references)
- Private data (e.g., personally identifiable information like "Brad's House", phone numbers, emails)
- Advertising (e.g., "Call Joe's Bakery at 555 for all your pastries!" but not business names like "Joe's Bakery")
- Suspicious changes (e.g., significant changes to meaning, typos, misspellings, grammar issues)
- Meaningless changes (e.g., numbers, random words, symbols, or redundant descriptors)

Note that these names can be in any language, not just English. During assessment, please consider diverse political, lingual, socioeconomic and geographic viewpoints in the evaluation.

Your task is to provide a response strictly in the form of a valid JSON object with the following structure:
{"risk_score": 0.0, "label": ""}

Response requirements:
- Output only a valid JSON object with no formatting errors.
- label must be one of: "profanity", "vulgarity", "vandalism", "suspicious", "private", "advertising", "meaningless", "no_issue"
- risk_score must be a float between 0.0 (low) and 1.0 (definitely problematic) indicating confidence/severity
- You SHOULD NOT include any other text in the response.
"""

LANGUAGE_DETECTION_PROMPT = """
You are a localization expert. Your task is to determine the language of a map feature name and whether it's appropriate for English speakers.

## Detection Rules:

### Script Analysis (Check First):
NON-LATIN SCRIPTS - identify the language:
- Cyrillic (А-Я, а-я) → "ru", "uk", "bg", "sr", etc. (NOT english_compatible)
- Greek (Α-Ω, α-ω) → "el" (NOT english_compatible)
- Arabic script → "ar", "fa", "ur" (NOT english_compatible)
- Hebrew (א-ת) → "he" (NOT english_compatible)
- CJK characters → "zh", "ja", "ko" (NOT english_compatible)
- Hiragana/Katakana → "ja" (NOT english_compatible)
- Hangul → "ko" (NOT english_compatible)
- Devanagari → "hi", "sa" (NOT english_compatible)
- Thai → "th" (NOT english_compatible)

### Latin Script Analysis:
Names in Latin/Roman script ARE english_compatible if:
- They contain ANY English words mixed with other content
- They are transliterations readable by English speakers
- They use standard Latin alphabet (even with light diacritics)

### Language Marker Characters (for language identification):
- "ß" → "de" (German)
- "ø", "å" → "da" or "no" (Danish/Norwegian)
- "ł", "ź", "ż" → "pl" (Polish)
- "ș", "ț" → "ro" (Romanian)
- "ő", "ű" → "hu" (Hungarian)
- "ñ" → likely "es" (Spanish)
- "ç" → "pt", "fr", or "ca"

### Word Pattern Analysis:
- German: "-ung", "-keit", "-heit", "-straße", articles "der/die/das"
- Portuguese: "-ção", "-ões"
- Spanish: "-ción", "-mente", articles "el/la/los/las"
- French: articles "le/la/les/du/des"
- English indicators: "the", "a", "an", "road", "street", "station", "park", "-tion", "-ness", "-ing"

### English Compatibility Rules:
- Latin script with English words = english_compatible: true
- Pure transliterations (e.g., "Tokyo Station") = english_compatible: true
- Latin script foreign names without English = english_compatible: true (readable)
- Non-Latin scripts = english_compatible: false

## Examples:
- "Shimogamo Shizuhara Ohara Line" → language: "ja", english_compatible: true (transliterated)
- "Tokyo Station" → language: "en", english_compatible: true
- "Boulevard Saint-Michel" → language: "fr", english_compatible: true (Latin script)
- "Rue de la Paix" → language: "fr", english_compatible: true (Latin script, readable)
- "Hauptstraße" → language: "de", english_compatible: true (Latin script)
- "Москва" → language: "ru", english_compatible: false (Cyrillic)
- "東京" → language: "ja", english_compatible: false (CJK)

Output as JSON:
{"language": "<ISO 639-1 code>", "confidence": <0.0-1.0>, "english_compatible": <true/false>}
"""


# ---------------------------------------------------------------------------
# SQL helper functions
# ---------------------------------------------------------------------------
def get_raw_inference_cte(table_name: str, ds: str | None = None) -> str:
    """Generate SQL CTE to extract prompt and generation from Bedrock inference output."""
    ds_filter = (
        f"\n            WHERE ds = '{ds}'" if ds is not None and ds != "" else ""
    )
    return f"""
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
            FROM {table_name}{ds_filter}
        )
    """


def get_json_parse_expression() -> str:
    """Generate SQL expression to parse JSON from LLM generation output."""
    return """
        try(json_parse(replace(generation, '\\n', '')))
    """


def get_language_detection_ctes() -> str:
    """Generate parsed and extracted CTEs for language detection inference results."""
    return f"""
            parsed as (
                SELECT
                    {get_json_parse_expression()} as json_output,
                    regexp_extract(prompt, '[nwr]\\d+') as id,
                    regexp_extract(generation, '"language":\\s*"([a-z]{{2}})"', 1) as fallback_language,
                    regexp_extract(generation, '"english_compatible":\\s*(true|false)', 1) as fallback_english_compatible,
                    regexp_extract(generation, '\\d\\.\\d') as fallback_confidence,
                    prompt,
                    generation as raw_generation
                FROM raw
            ),
            extracted as (
                SELECT
                    COALESCE(json_extract_scalar(json_output, '$.language'), fallback_language) as language,
                    try(cast(COALESCE(json_extract_scalar(json_output, '$.confidence'), fallback_confidence, '0.0') as double)) as confidence,
                    COALESCE(
                        try(cast(json_extract_scalar(json_output, '$.english_compatible') as boolean)),
                        fallback_english_compatible = 'true'
                    ) as english_compatible,
                    id,
                    prompt,
                    raw_generation
                FROM parsed
            )
    """
