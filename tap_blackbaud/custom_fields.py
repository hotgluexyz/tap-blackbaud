"""Constituent custom-field schema and record helpers."""

import copy

CUSTOM_FIELD_PREFIX = "cf__"


TYPE_SCHEMAS = {
    "Text": {"type": ["string", "null"]},
    "Number": {"type": ["number", "null"]},
    "Date": {"type": ["string", "null"], "format": "date-time"},
    "Currency": {"type": ["number", "null"]},
    "Boolean": {"type": ["boolean", "null"]},
    "CodeTableEntry": {"type": ["string", "null"]},
    "ConstituentId": {"type": ["string", "null"]},
    "FuzzyDate": {
        "type": ["object", "null"],
        "properties": {
            "d": {"type": ["integer", "null"]},
            "m": {"type": ["integer", "null"]},
            "y": {"type": ["integer", "null"]},
        },
    },
}


def property_name(category):
    return CUSTOM_FIELD_PREFIX + category


def extend_schema(schema, categories):
    """Add one flat property for each non-conflicting custom-field category."""
    schema = copy.deepcopy(schema)
    properties = schema["properties"]
    for category in categories:
        if not isinstance(category, dict):
            continue
        name = category.get("name")
        field_schema = TYPE_SCHEMAS.get(category.get("type"))
        if (
            not isinstance(name, str)
            or not name.strip()
            or not field_schema
        ):
            continue
        name = property_name(name)
        if name in properties:
            continue
        if category.get("one_per_record") is False:
            field_schema = {"type": ["array", "null"], "items": field_schema}
        properties[name] = field_schema
    return schema


def flatten_custom_fields(row, properties, custom_fields):
    """Add selected custom-field values to their matching flat category keys."""
    values = {}
    for custom_field in custom_fields:
        if not isinstance(custom_field, dict):
            continue
        name = custom_field.get("category")
        if not isinstance(name, str):
            continue
        name = property_name(name)
        if name not in properties:
            continue
        values.setdefault(name, []).append(custom_field.get("value"))

    for name, field_values in values.items():
        if "array" in properties[name].get("type", []):
            row[name] = field_values
        else:
            row[name] = field_values[0]
