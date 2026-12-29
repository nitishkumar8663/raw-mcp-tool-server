"""Hand-rolled JSON-Schema validation: types, required, ranges,
lengths, patterns, enums, additionalProperties, nested schemas."""

import unittest

from rawmcp.validate import ValidationError, validate, validate_or_raise


class TestValidate(unittest.TestCase):
    def test_valid_object(self):
        errors = validate({"text": "hi", "top_k": 3}, {
            "type": "object",
            "properties": {
                "text": {"type": "string", "minLength": 1},
                "top_k": {"type": "integer", "minimum": 1, "maximum": 20},
            },
            "required": ["text"],
            "additionalProperties": False,
        })
        self.assertEqual(errors, [])

    def test_missing_required(self):
        errors = validate({"top_k": 3}, {
            "type": "object",
            "properties": {"text": {"type": "string"}},
            "required": ["text"],
        })
        self.assertEqual(len(errors), 1)
        self.assertIn("text", errors[0])

    def test_wrong_type(self):
        errors = validate({"text": 5}, {
            "type": "object",
            "properties": {"text": {"type": "string"}},
        })
        self.assertEqual(len(errors), 1)
        self.assertIn("string", errors[0])

    def test_integer_rejects_bool(self):
        errors = validate(True, {"type": "integer"})
        self.assertEqual(len(errors), 1)

    def test_integer_rejects_float(self):
        errors = validate(1.5, {"type": "integer"})
        self.assertEqual(len(errors), 1)

    def test_number_accepts_int_and_float(self):
        self.assertEqual(validate(2, {"type": "number"}), [])
        self.assertEqual(validate(2.5, {"type": "number"}), [])

    def test_minimum_maximum(self):
        schema = {"type": "integer", "minimum": 1, "maximum": 20}
        self.assertEqual(len(validate(0, schema)), 1)
        self.assertIn("minimum", validate(0, schema)[0])
        self.assertEqual(len(validate(21, schema)), 1)
        self.assertEqual(validate(20, schema), [])

    def test_min_max_length(self):
        schema = {"type": "string", "minLength": 1, "maxLength": 3}
        self.assertEqual(len(validate("", schema)), 1)
        self.assertEqual(len(validate("abcd", schema)), 1)
        self.assertEqual(validate("abc", schema), [])

    def test_pattern(self):
        schema = {"type": "string", "pattern": r"^read|write$"}
        self.assertEqual(validate("read", schema), [])
        self.assertEqual(len(validate("admin", schema)), 1)

    def test_enum(self):
        schema = {"type": "string", "enum": ["read", "write"]}
        self.assertEqual(validate("read", schema), [])
        self.assertEqual(len(validate("admin", schema)), 1)

    def test_additional_properties_false(self):
        errors = validate({"text": "x", "bogus": 1}, {
            "type": "object",
            "properties": {"text": {"type": "string"}},
            "additionalProperties": False,
        })
        self.assertEqual(len(errors), 1)
        self.assertIn("bogus", errors[0])

    def test_additional_properties_schema(self):
        errors = validate({"a": "x", "b": 2}, {
            "type": "object",
            "properties": {},
            "additionalProperties": {"type": "string"},
        })
        self.assertEqual(len(errors), 1)

    def test_nested_properties(self):
        errors = validate({"meta": {"count": "three"}}, {
            "type": "object",
            "properties": {"meta": {
                "type": "object",
                "properties": {"count": {"type": "integer"}},
                "required": ["count"],
            }},
        })
        self.assertEqual(len(errors), 1)
        self.assertIn("$.meta.count", errors[0])

    def test_array_items(self):
        errors = validate(["a", 2], {
            "type": "array",
            "items": {"type": "string"},
        })
        self.assertEqual(len(errors), 1)
        self.assertIn("$[1]", errors[0])

    def test_array_min_max_items(self):
        schema = {"type": "array", "minItems": 1, "maxItems": 2}
        self.assertEqual(len(validate([], schema)), 1)
        self.assertEqual(len(validate([1, 2, 3], schema)), 1)
        self.assertEqual(validate([1], schema), [])

    def test_validate_or_raise(self):
        with self.assertRaises(ValidationError) as ctx:
            validate_or_raise({"x": 1}, {
                "type": "object",
                "properties": {"x": {"type": "string"}},
            })
        self.assertEqual(len(ctx.exception.errors), 1)
        self.assertEqual(
            validate_or_raise({"x": "s"}, {
                "type": "object",
                "properties": {"x": {"type": "string"}},
            }),
            {"x": "s"})

    def test_multiple_errors_all_reported(self):
        errors = validate({"a": 1}, {
            "type": "object",
            "properties": {"a": {"type": "string"},
                           "b": {"type": "string"}},
            "required": ["a", "b"],
        })
        self.assertEqual(len(errors), 2)


if __name__ == "__main__":
    unittest.main()
