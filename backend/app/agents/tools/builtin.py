"""Safe, deterministic built-in tools (no eval, exec, shell, or filesystem access)."""

import ast
import json
import operator
import re
from typing import Any, Dict, Union

from pydantic import BaseModel, ConfigDict, Field

from app.agents.tools.base import BaseTool
from app.agents.tools.registry import ToolRegistry

# --- 1. Text Analysis Tool ---


class TextAnalysisInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: str = Field(..., min_length=1, max_length=50000)


class TextAnalysisOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    char_count: int
    word_count: int
    line_count: int
    sentence_count: int


class TextAnalysisTool(BaseTool[TextAnalysisInput, TextAnalysisOutput]):
    """Compute deterministic text statistics."""

    name = "text_analysis"
    description = "Compute character, word, line, and sentence counts for text."
    input_schema = TextAnalysisInput
    output_schema = TextAnalysisOutput
    required_capabilities = ("analysis",)
    timeout_seconds = 2.0
    enabled = True

    async def run(self, validated_input: TextAnalysisInput) -> TextAnalysisOutput:
        text = validated_input.text
        words = [w for w in text.split() if w]
        lines = text.splitlines() or [text]
        sentences = [s for s in re.split(r"[.!?]+", text) if s.strip()]
        return TextAnalysisOutput(
            char_count=len(text),
            word_count=len(words),
            line_count=len(lines),
            sentence_count=len(sentences),
        )


# --- 2. Structured JSON Extraction Tool ---


class JsonExtractionInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    raw_text: str = Field(..., min_length=1, max_length=50000)


class JsonExtractionOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    extracted: Union[Dict[str, Any], list[Any]]


class JsonExtractionTool(BaseTool[JsonExtractionInput, JsonExtractionOutput]):
    """Extract and validate a JSON object or array from text."""

    name = "json_extraction"
    description = "Extract a valid JSON object or array from raw or fenced text."
    input_schema = JsonExtractionInput
    output_schema = JsonExtractionOutput
    required_capabilities = ("research",)
    timeout_seconds = 2.0
    enabled = True

    async def run(
        self, validated_input: JsonExtractionInput
    ) -> JsonExtractionOutput:
        raw = validated_input.raw_text.strip()
        fenced = re.search(r"```(?:json)?\s*([\s\S]*?)\s*```", raw, re.IGNORECASE)
        candidate = fenced.group(1).strip() if fenced else raw

        parsed = json.loads(candidate)
        if not isinstance(parsed, (dict, list)):
            raise ValueError("Extracted JSON must be an object or array.")
        return JsonExtractionOutput(extracted=parsed)


# --- 3. Restricted Arithmetic Calculator Tool (No eval/exec) ---

_MAX_EXPR_LENGTH = 200
_MAX_AST_NODES = 50
_MAX_EXPONENT = 100

_BIN_OPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
    ast.Pow: operator.pow,
}

_UNARY_OPS = {
    ast.UAdd: operator.pos,
    ast.USub: operator.neg,
}


def safe_calculate(expression: str) -> float:
    """Safely evaluate a bounded basic arithmetic expression using ast.parse."""
    cleaned = expression.strip()
    if not cleaned or len(cleaned) > _MAX_EXPR_LENGTH:
        raise ValueError("Arithmetic expression is empty or exceeds max length.")

    tree = ast.parse(cleaned, mode="eval")
    node_count = sum(1 for _ in ast.walk(tree))
    if node_count > _MAX_AST_NODES:
        raise ValueError("Arithmetic expression exceeds maximum complexity.")

    def _eval_node(node: ast.AST) -> float:
        if isinstance(node, ast.Expression):
            return _eval_node(node.body)
        if isinstance(node, ast.Constant):
            if isinstance(node.value, bool) or not isinstance(
                node.value, (int, float)
            ):
                raise ValueError("Only numeric constants are allowed.")
            return float(node.value)
        if isinstance(node, ast.UnaryOp):
            op_fn = _UNARY_OPS.get(type(node.op))
            if op_fn is None:
                raise ValueError("Unsupported unary operator.")
            return float(op_fn(_eval_node(node.operand)))
        if isinstance(node, ast.BinOp):
            op_fn = _BIN_OPS.get(type(node.op))
            if op_fn is None:
                raise ValueError("Unsupported binary operator.")
            left = _eval_node(node.left)
            right = _eval_node(node.right)
            if isinstance(node.op, ast.Pow) and abs(right) > _MAX_EXPONENT:
                raise ValueError("Exponent exceeds safe limit.")
            if isinstance(node.op, (ast.Div, ast.FloorDiv, ast.Mod)) and right == 0:
                raise ValueError("Division by zero is not allowed.")
            return float(op_fn(left, right))
        raise ValueError(f"Unsupported syntax element: {type(node).__name__}")

    return _eval_node(tree)


class CalculatorInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expression: str = Field(..., min_length=1, max_length=_MAX_EXPR_LENGTH)


class CalculatorOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expression: str
    result: float


class CalculatorTool(BaseTool[CalculatorInput, CalculatorOutput]):
    """Safely evaluate basic arithmetic expressions without eval/exec."""

    name = "calculator"
    description = "Evaluate basic arithmetic (+, -, *, /, //, %, **) safely."
    input_schema = CalculatorInput
    output_schema = CalculatorOutput
    required_capabilities = ("cost_estimation",)
    timeout_seconds = 2.0
    enabled = True

    async def run(self, validated_input: CalculatorInput) -> CalculatorOutput:
        value = safe_calculate(validated_input.expression)
        return CalculatorOutput(
            expression=validated_input.expression.strip(),
            result=value,
        )


def create_default_tool_registry() -> ToolRegistry:
    """Create a ToolRegistry populated with built-in deterministic tools."""
    registry = ToolRegistry()
    registry.register(TextAnalysisTool())
    registry.register(JsonExtractionTool())
    registry.register(CalculatorTool())
    return registry
