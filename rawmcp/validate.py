"""Hand-rolled JSON-Schema validation (subset), stdlib only.

No Pydantic on this host (checked 2026-11-20: ``import pydantic`` fails
on the Spark's Python 3.12) and no third-party validator is used, so the
subset below is implemented from scratch. It covers everything the tool
input schemas in this project need:

  type (string/integer/number/boolean/object/array/null), required,
  properties, additionalProperties (bool or schema), minimum/maximum,
  exclusiveMinimum/exclusiveMaximum, minLength/maxLength, pattern,
  enum, const, items, minItems/maxItems, uniqueItems.

``validate(instance, schema)`` returns a list of human-readable error
strings (empty list = valid). ``ValidationError`` carries that list.
"""

import re

_TYPE_CHECKS = {
    "string": lambda v: isinstance(v, str),
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "number": lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
    "boolean": lambda v: isinstance(v, bool),
    "object": lambda v: isinstance(v, dict),
    "array": lambda v: isinstance(v, list),
    "null": lambda v: v is None,
}


class ValidationError(Exception):
    """Raised by validate_or_raise; carries the list of problems."""

    def __init__(self, errors):
        super().__init__("; ".join(errors) if errors else "invalid value")
        self.errors = list(errors)


def validate(instance, schema, path="$"):
    """Return a list of error strings; [] means the instance is valid."""
    errors = []
    if not isinstance(schema, dict):
        return errors

    if "const" in schema and instance != schema["const"]:
        errors.append(f"{path}: must equal {schema['const']!r}")
    if "enum" in schema and instance not in schema["enum"]:
        errors.append(f"{path}: must be one of {schema['enum']!r}")

    types = schema.get("type")
    if types is not None:
        if isinstance(types, str):
            types = [types]
        if not any(
            _TYPE_CHECKS.get(t, lambda v: False)(instance) for t in types
        ):
            errors.append(
                f"{path}: expected type {'/'.join(types)}, "
                f"got {type(instance).__name__}"
            )
            return errors  # further checks are meaningless on a wrong type

    if isinstance(instance, dict):
        for key in schema.get("required", []):
            if key not in instance:
                errors.append(f"{path}: missing required property '{key}'")
        props = schema.get("properties", {})
        for key, value in instance.items():
            if key in props:
                errors.extend(
                    validate(value, props[key], f"{path}.{key}")
                )
            else:
                additional = schema.get("additionalProperties", True)
                if additional is False:
                    errors.append(
                        f"{path}: additional property '{key}' is not allowed"
                    )
                elif isinstance(additional, dict):
                    errors.extend(
                        validate(value, additional, f"{path}.{key}")
                    )
    elif isinstance(instance, str):
        if "minLength" in schema and len(instance) < schema["minLength"]:
            errors.append(
                f"{path}: string shorter than minLength "
                f"{schema['minLength']}"
            )
        if "maxLength" in schema and len(instance) > schema["maxLength"]:
            errors.append(
                f"{path}: string longer than maxLength {schema['maxLength']}"
            )
        if "pattern" in schema:
            try:
                if not re.search(schema["pattern"], instance):
                    errors.append(
                        f"{path}: does not match pattern "
                        f"{schema['pattern']!r}"
                    )
            except re.error:
                errors.append(f"{path}: schema has an invalid pattern")
    elif isinstance(instance, (int, float)) and not isinstance(instance, bool):
        if "minimum" in schema and instance < schema["minimum"]:
            errors.append(f"{path}: {instance} is less than minimum "
                          f"{schema['minimum']}")
        if "maximum" in schema and instance > schema["maximum"]:
            errors.append(f"{path}: {instance} is greater than maximum "
                          f"{schema['maximum']}")
        if "exclusiveMinimum" in schema:
            bound = schema["exclusiveMinimum"]
            limit = bound if isinstance(bound, (int, float)) else None
            if isinstance(bound, bool):
                if bound and "minimum" in schema and instance <= schema["minimum"]:
                    errors.append(f"{path}: must be greater than "
                                  f"{schema['minimum']}")
            elif limit is not None and instance <= limit:
                errors.append(f"{path}: must be greater than {limit}")
        if "exclusiveMaximum" in schema:
            bound = schema["exclusiveMaximum"]
            limit = bound if isinstance(bound, (int, float)) else None
            if isinstance(bound, bool):
                if bound and "maximum" in schema and instance >= schema["maximum"]:
                    errors.append(f"{path}: must be less than "
                                  f"{schema['maximum']}")
            elif limit is not None and instance >= limit:
                errors.append(f"{path}: must be less than {limit}")
    elif isinstance(instance, list):
        if "minItems" in schema and len(instance) < schema["minItems"]:
            errors.append(
                f"{path}: array shorter than minItems {schema['minItems']}"
            )
        if "maxItems" in schema and len(instance) > schema["maxItems"]:
            errors.append(
                f"{path}: array longer than maxItems {schema['maxItems']}"
            )
        if schema.get("uniqueItems"):
            seen = set()
            for item in instance:
                try:
                    key = ("json", json_repr(item))
                except TypeError:
                    key = ("id", id(item))
                if key in seen:
                    errors.append(f"{path}: array items must be unique")
                    break
                seen.add(key)
        items_schema = schema.get("items")
        if isinstance(items_schema, dict):
            for i, item in enumerate(instance):
                errors.extend(validate(item, items_schema, f"{path}[{i}]"))
    return errors


def json_repr(value):
    import json

    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def validate_or_raise(instance, schema):
    """Validate and raise ValidationError with all problems, if any."""
    errors = validate(instance, schema)
    if errors:
        raise ValidationError(errors)
    return instance
