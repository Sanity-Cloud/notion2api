from app.core.models import normalize_model_lookup_key
import os
import threading
import time
import uuid

from app.logger import logger
from app.model_restriction_cache import ModelRestrictionCache
from app.independent_model_catalog import WORKSPACE_KEY, curated_ui_envelope
from app.workspace_routing import SANITY_MONKEY
from app.model_catalog import (
    CatalogEnvelope,
    ModelCatalogService,
    ModelCatalogUnavailable,
    ModelSelectionError,
    get_model_catalog_source,
    model_by_id,
    resolve_reasoning_effort,
)



# The user accepted this exact cached workspace inventory on 2026-11-22.
# This does not update its source timestamp or prove provider execution.
# Changing the pinned SHA or model count requires a separate inventory decision.
ACCEPTED_CACHE_SHA256 = "f9feed133087743274253b54277217429456e986a0057657b3f93f49868456f2"
ACCEPTED_CACHE_MODEL_COUNT = 41
ACCEPTED_CACHE_DATE = "2026-11-22"

MODEL_MAP: dict[str, str] = {
    # Anthropic
    "claude-sonnet4.6": "almond-croissant-low",
    "claude-sonnet-4.6": "almond-croissant-low",
    "sonnet-4.6": "almond-croissant-low",
    "sonnet4.6": "almond-croissant-low",
    "claude-sonnet5": "angel-cake-high",
    "claude-sonnet-5": "angel-cake-high",
    "sonnet-5": "angel-cake-high",
    "sonnet5": "angel-cake-high",
    "claude-opus4.6": "avocado-froyo-medium",
    "claude-opus-4.6": "avocado-froyo-medium",
    "opus-4.6": "avocado-froyo-medium",
    "opus4.6": "avocado-froyo-medium",
    "claude-opus4.7": "apricot-sorbet-high",
    "claude-opus-4.7": "apricot-sorbet-high",
    "opus-4.7": "apricot-sorbet-high",
    "opus4.7": "apricot-sorbet-high",
    "claude-opus4.8": "ambrosia-tart-high",
    "claude-opus-4.8": "ambrosia-tart-high",
    "opus-4.8": "ambrosia-tart-high",
    "opus4.8": "ambrosia-tart-high",
    "claude-opus5": "agave-flan",
    "claude-opus-5": "agave-flan",
    "opus-5": "agave-flan",
    "opus5": "agave-flan",
    "claude-haiku4.5": "anthropic-haiku-4.5",
    "haiku-4.5": "anthropic-haiku-4.5",
    "haiku4.5": "anthropic-haiku-4.5",
    "claude-fable5": "acai-budino-high",
    "claude-fable-5": "acai-budino-high",
    "fable-5": "acai-budino-high",
    "fable5": "acai-budino-high",
    "claude-fable5-high": "acai-budino-high",
    "claude-fable-5-high": "acai-budino-high",
    "fable5-high": "acai-budino-high",

    # OpenAI
    "gpt-6-astra": "orlando-quinn",
    "orlando-quinn": "orlando-quinn",
    "gpt-5.6-sol": "orange-mousse",
    "gpt-5.6sol": "orange-mousse",
    "sol": "orange-mousse",
    "gpt-5.6-terra": "orchid-muffin",
    "gpt-5.6terra": "orchid-muffin",
    "terra": "orchid-muffin",
    "gpt-5.6-luna": "olive-jellyroll",
    "gpt-5.6luna": "olive-jellyroll",
    "luna": "olive-jellyroll",
    "gpt-5.2": "oatmeal-cookie",
    "gpt-5.4": "oval-kumquat-medium",
    "gpt-5.5": "opal-quince-medium",
    "gpt-6-astra": "orlando-quinn",
    "gpt-5.4mini": "oregon-grape-medium",
    "gpt-5.4nano": "otaheite-apple-medium",

    # Google
    "gemini-3-flash": "gingerbread",
    "gemini-3flash": "gingerbread",
    "gemini-3.1-pro": "galette-medium-thinking",
    "gemini-3.1pro": "galette-medium-thinking",
    "gemini-3.5flash": "vertex-gemini-3.5-flash",
    "gemini-3.5-flash": "vertex-gemini-3.5-flash",
    "gemini-2.5flash": "vertex-gemini-2.5-flash",
    "gemini-2.5-flash": "vertex-gemini-2.5-flash",

    # xAI
    "grok-4.3": "xigua-mochi-medium",
    "grok-4.5": "strawberry-whoopiepie",
    "spacexai-4.5": "strawberry-whoopiepie",
    "spacex-ai-4.5": "strawberry-whoopiepie",
    "grok-build0.1": "xinomavro-cake",

    # Other
    "minimax-m2.5": "fireworks-minimax-m2.5",
    "kimi-2.6": "fireworks-kimi-k2.6",
    "kimi-k2.6": "fireworks-kimi-k2.6",
    "kimi-2.7": "fireworks-kimi-k2.7",
    "kimi-2.7-code": "fireworks-kimi-k2.7",
    "kimi-k2.7": "fireworks-kimi-k2.7",
    "kimi-k2.7-code": "fireworks-kimi-k2.7",
    "kimi-3": "fireworks-kimi-k3",
    "kimi-k3": "fireworks-kimi-k3",
    "deepseek-v4pro": "baseten-deepseek-v4-pro",
    "glm-5.2": "baseten-glm-5.2",

    # Additional compatibility aliases requested
    "claude-haiku-4.5": "anthropic-haiku-4.5",
    "gpt-5.4-mini": "oregon-grape-medium",
    "gpt-5.4-nano": "otaheite-apple-medium",
    "deepseek-v4-pro": "baseten-deepseek-v4-pro",
    "grok-build-0.1": "xinomavro-cake",

    # Backend Model IDs mapping to themselves
    "orange-mousse": "orange-mousse",
    "orchid-muffin": "orchid-muffin",
    "olive-jellyroll": "olive-jellyroll",
    "oatmeal-cookie": "oatmeal-cookie",
    "oval-kumquat-medium": "oval-kumquat-medium",
    "opal-quince-medium": "opal-quince-medium",
    "orlando-quinn": "orlando-quinn",
    "vertex-gemini-2.5-flash": "vertex-gemini-2.5-flash",
    "vertex-gemini-3.5-flash": "vertex-gemini-3.5-flash",
    "almond-croissant-low": "almond-croissant-low",
    "angel-cake-high": "angel-cake-high",
    "avocado-froyo-medium": "avocado-froyo-medium",
    "apricot-sorbet-high": "apricot-sorbet-high",
    "ambrosia-tart-high": "ambrosia-tart-high",
    "agave-flan": "agave-flan",
    "oregon-grape-medium": "oregon-grape-medium",
    "otaheite-apple-medium": "otaheite-apple-medium",
    "fireworks-minimax-m2.5": "fireworks-minimax-m2.5",
    "fireworks-kimi-k2.6": "fireworks-kimi-k2.6",
    "fireworks-kimi-k2.7": "fireworks-kimi-k2.7",
    "fireworks-kimi-k3": "fireworks-kimi-k3",
    "baseten-deepseek-v4-pro": "baseten-deepseek-v4-pro",
    "baseten-glm-5.2": "baseten-glm-5.2",
    "xigua-mochi-medium": "xigua-mochi-medium",
    "strawberry-whoopiepie": "strawberry-whoopiepie",
    "xinomavro-cake": "xinomavro-cake",
    "galette-medium-thinking": "galette-medium-thinking",
    "anthropic-haiku-4.5": "anthropic-haiku-4.5",
    "gingerbread": "gingerbread",
    "acai-budino": "acai-budino-high",
    "acai-budino-high": "acai-budino-high",
}

NOTION_MODEL_REVERSE_MAP: dict[str, str] = {
    # Anthropic
    "almond-croissant-low": "claude-sonnet4.6",
    "angel-cake-high": "claude-sonnet5",
    "avocado-froyo-medium": "claude-opus4.6",
    "apricot-sorbet-high": "claude-opus4.7",
    "ambrosia-tart-high": "claude-opus4.8",
    "agave-flan": "claude-opus5",
    "anthropic-haiku-4.5": "claude-haiku4.5",
    "acai-budino-high": "claude-fable5",

    # OpenAI
    "orlando-quinn": "gpt-6-astra",
    "orange-mousse": "gpt-5.6-sol",
    "orchid-muffin": "gpt-5.6-terra",
    "olive-jellyroll": "gpt-5.6-luna",
    "oatmeal-cookie": "gpt-5.2",
    "oval-kumquat-medium": "gpt-5.4",
    "opal-quince-medium": "gpt-5.5",
    "orlando-quinn": "gpt-6-astra",
    "oregon-grape-medium": "gpt-5.4mini",
    "otaheite-apple-medium": "gpt-5.4nano",

    # Google
    "gingerbread": "gemini-3flash",
    "galette-medium-thinking": "gemini-3.1pro",
    "vertex-gemini-3.5-flash": "gemini-3.5flash",
    "vertex-gemini-2.5-flash": "gemini-2.5flash",

    # xAI
    "xigua-mochi-medium": "grok-4.3",
    "strawberry-whoopiepie": "spacexai-4.5",
    "xinomavro-cake": "grok-build0.1",

    # Other
    "fireworks-minimax-m2.5": "minimax-m2.5",
    "fireworks-kimi-k2.6": "kimi-2.6",
    "fireworks-kimi-k2.7": "kimi-2.7-code",
    "fireworks-kimi-k3": "kimi-3",
    "baseten-deepseek-v4-pro": "deepseek-v4pro",
    "baseten-glm-5.2": "glm-5.2",
}

DISPLAY_NAMES: dict[str, str] = {
    # Aliases
    "claude-sonnet4.6": "Claude Sonnet 4.6",
    "claude-sonnet5": "Claude Sonnet 5",
    "claude-opus4.6": "Claude Opus 4.6",
    "claude-opus4.7": "Claude Opus 4.7",
    "claude-opus4.8": "Claude Opus 4.8",
    "claude-opus5": "Claude Opus 5",
    "claude-opus-5": "Claude Opus 5",
    "opus-5": "Claude Opus 5",
    "opus5": "Claude Opus 5",
    "claude-haiku4.5": "Claude Haiku 4.5",
    "claude-fable5": "Fable 5",
    "claude-fable5-high": "Fable 5",
    "claude-fable-5-high": "Fable 5",
    "fable5-high": "Fable 5",
    "gpt-6-astra": "GPT-6 Astra",
    "gpt-5.6-sol": "GPT-5.6 Sol",
    "gpt-5.6-terra": "GPT-5.6 Terra",
    "gpt-5.6-luna": "GPT-5.6 Luna",
    "gpt-5.2": "GPT-5.2",
    "gpt-5.4": "GPT-5.4",
    "gpt-5.4mini": "GPT-5.4 Mini",
    "gpt-5.4nano": "GPT-5.4 Nano",
    "gpt-5.5": "GPT-5.5",
    "gpt-6-astra": "GPT-6 Astra",
    "gemini-3flash": "Gemini 3 Flash",
    "gemini-3-flash": "Gemini 3 Flash",
    "gemini-3.1pro": "Gemini 3.1 Pro",
    "gemini-3.1-pro": "Gemini 3.1 Pro",
    "gemini-3.5flash": "Gemini 3.5 Flash",
    "gemini-2.5flash": "Gemini 2.5 Flash",
    "grok-4.3": "Grok 4.3",
    "grok-4.5": "SpaceXAI 4.5",
    "spacexai-4.5": "SpaceXAI 4.5",
    "spacex-ai-4.5": "SpaceXAI 4.5",
    "grok-build0.1": "Grok Build 0.1",
    "minimax-m2.5": "MiniMax M2.5",
    "kimi-2.6": "Kimi 2.6",
    "kimi-2.7": "Kimi K2.7 Code",
    "kimi-2.7-code": "Kimi K2.7 Code",
    "kimi-k2.7": "Kimi K2.7 Code",
    "kimi-k2.7-code": "Kimi K2.7 Code",
    "kimi-3": "Kimi K3",
    "kimi-k3": "Kimi K3",
    "deepseek-v4pro": "DeepSeek V4 Pro",
    "glm-5.2": "GLM 5.2",

    # Backend Model IDs
    "orlando-quinn": "GPT-6 Astra",
    "orange-mousse": "GPT-5.6 Sol",
    "orchid-muffin": "GPT-5.6 Terra",
    "olive-jellyroll": "GPT-5.6 Luna",
    "oatmeal-cookie": "GPT-5.2",
    "oval-kumquat-medium": "GPT-5.4",
    "opal-quince-medium": "GPT-5.5",
    "orlando-quinn": "GPT-6 Astra",
    "vertex-gemini-2.5-flash": "Gemini 2.5 Flash",
    "vertex-gemini-3.5-flash": "Gemini 3.5 Flash",
    "almond-croissant-low": "Sonnet 4.6",
    "angel-cake-high": "Sonnet 5",
    "avocado-froyo-medium": "Opus 4.6",
    "apricot-sorbet-high": "Opus 4.7",
    "ambrosia-tart-high": "Opus 4.8",
    "agave-flan": "Opus 5",
    "oregon-grape-medium": "GPT-5.4 Mini",
    "otaheite-apple-medium": "GPT-5.4 Nano",
    "fireworks-minimax-m2.5": "MiniMax M2.5",
    "fireworks-kimi-k2.6": "Kimi K2.6",
    "fireworks-kimi-k2.7": "Kimi K2.7 Code",
    "fireworks-kimi-k3": "Kimi K3",
    "baseten-deepseek-v4-pro": "DeepSeek V4 Pro",
    "baseten-glm-5.2": "GLM 5.2",
    "xigua-mochi-medium": "Grok 4.3",
    "strawberry-whoopiepie": "SpaceXAI 4.5",
    "xinomavro-cake": "Grok Build 0.1",
    "galette-medium-thinking": "Gemini 3.1 Pro",
    "anthropic-haiku-4.5": "Haiku 4.5",
    "gingerbread": "Gemini 3 Flash",
    "acai-budino-high": "Fable 5",
}


# Only canonical Notion model codenames are advertised by /v1/models.
# Friendly names and compatibility aliases remain accepted for requests through MODEL_MAP.
STATIC_DISABLED_MODEL_IDS: set[str] = {"acai-budino-high"}
EXPOSED_MODEL_IDS: tuple[str, ...] = tuple(
    model_id
    for model_id in NOTION_MODEL_REVERSE_MAP
    if model_id not in STATIC_DISABLED_MODEL_IDS
)

MODEL_DISPLAY_GROUPS: dict[str, str] = {
    "orlando-quinn": "intelligent",
    "orange-mousse": "intelligent",
    "orchid-muffin": "intelligent",
    "olive-jellyroll": "fast",
    "oatmeal-cookie": "fast",
    "oval-kumquat-medium": "fast",
    "opal-quince-medium": "intelligent",
    "orlando-quinn": "intelligent",
    "vertex-gemini-3.5-flash": "fast",
    "almond-croissant-low": "fast",
    "angel-cake-high": "intelligent",
    "avocado-froyo-medium": "intelligent",
    "apricot-sorbet-high": "intelligent",
    "ambrosia-tart-high": "intelligent",
    "agave-flan": "intelligent",
    "oregon-grape-medium": "fast",
    "otaheite-apple-medium": "fast",
    "fireworks-kimi-k2.6": "intelligent",
    "fireworks-kimi-k2.7": "intelligent",
    "fireworks-kimi-k3": "intelligent",
    "baseten-deepseek-v4-pro": "intelligent",
    "baseten-glm-5.2": "intelligent",
    "xigua-mochi-medium": "intelligent",
    "strawberry-whoopiepie": "intelligent",
    "xinomavro-cake": "intelligent",
    "galette-medium-thinking": "intelligent",
    "anthropic-haiku-4.5": "fast",
    "gingerbread": "fast",
    "acai-budino-high": "intelligent",
}

MODEL_CARD_ATTRIBUTES: dict[str, dict[str, int]] = {
    "orlando-quinn": {"speed": 4, "intelligence": 4, "cost": 3},
    "orange-mousse": {"speed": 3, "intelligence": 5, "cost": 5},
    "orchid-muffin": {"speed": 4, "intelligence": 4, "cost": 4},
    "olive-jellyroll": {"speed": 5, "intelligence": 3, "cost": 2},
    "oatmeal-cookie": {"speed": 4, "intelligence": 4, "cost": 3},
    "oval-kumquat-medium": {"speed": 4, "intelligence": 5, "cost": 4},
    "opal-quince-medium": {"speed": 4, "intelligence": 5, "cost": 5},
    "vertex-gemini-3.5-flash": {"speed": 5, "intelligence": 3, "cost": 3},
    "almond-croissant-low": {"speed": 3, "intelligence": 5, "cost": 4},
    "angel-cake-high": {"speed": 3, "intelligence": 5, "cost": 3},
    "avocado-froyo-medium": {"speed": 2, "intelligence": 5, "cost": 5},
    "apricot-sorbet-high": {"speed": 2, "intelligence": 5, "cost": 5},
    "ambrosia-tart-high": {"speed": 2, "intelligence": 5, "cost": 5},
    "agave-flan": {"speed": 2, "intelligence": 5, "cost": 5},
    "oregon-grape-medium": {"speed": 5, "intelligence": 2, "cost": 2},
    "otaheite-apple-medium": {"speed": 5, "intelligence": 1, "cost": 1},
    "fireworks-kimi-k2.6": {"speed": 5, "intelligence": 4, "cost": 2},
    "fireworks-kimi-k2.7": {"speed": 5, "intelligence": 4, "cost": 2},
    "fireworks-kimi-k3": {"speed": 3, "intelligence": 5, "cost": 5},
    "baseten-deepseek-v4-pro": {"speed": 3, "intelligence": 5, "cost": 4},
    "baseten-glm-5.2": {"speed": 3, "intelligence": 5, "cost": 3},
    "xigua-mochi-medium": {"speed": 3, "intelligence": 5, "cost": 4},
    "strawberry-whoopiepie": {"speed": 3, "intelligence": 5, "cost": 4},
    "xinomavro-cake": {"speed": 3, "intelligence": 5, "cost": 4},
    "anthropic-haiku-4.5": {"speed": 5, "intelligence": 2, "cost": 2},
    "gingerbread": {"speed": 5, "intelligence": 2, "cost": 2},
    "acai-budino-high": {"speed": 2, "intelligence": 5, "cost": 5},
}

MODEL_FAMILIES: dict[str, str] = {
    "orlando-quinn": "openai",
    "almond-croissant-low": "anthropic",
    "angel-cake-high": "anthropic",
    "avocado-froyo-medium": "anthropic",
    "apricot-sorbet-high": "anthropic",
    "ambrosia-tart-high": "anthropic",
    "agave-flan": "anthropic",
    "anthropic-haiku-4.5": "anthropic",
    "acai-budino-high": "anthropic",
    "orange-mousse": "openai",
    "orchid-muffin": "openai",
    "olive-jellyroll": "openai",
    "oatmeal-cookie": "openai",
    "oval-kumquat-medium": "openai",
    "opal-quince-medium": "openai",
    "orlando-quinn": "openai",
    "oregon-grape-medium": "openai",
    "otaheite-apple-medium": "openai",
    "gingerbread": "gemini",
    "galette-medium-thinking": "gemini",
    "vertex-gemini-3.5-flash": "gemini",
    "vertex-gemini-2.5-flash": "gemini",
    "xigua-mochi-medium": "xai",
    "strawberry-whoopiepie": "xai",
    "xinomavro-cake": "xai",
    "fireworks-minimax-m2.5": "minimax",
    "fireworks-kimi-k2.6": "kimi",
    "fireworks-kimi-k2.7": "kimi",
    "fireworks-kimi-k3": "kimi",
    "baseten-deepseek-v4-pro": "deepseek",
    "baseten-glm-5.2": "glm",
}

MODEL_ICONS: dict[str, str] = {
    # Anthropic
    "claude-sonnet4.6": "✳️",
    "claude-sonnet5": "✳️",
    "claude-opus4.6": "✳️",
    "claude-opus4.7": "✳️",
    "claude-opus4.8": "✳️",
    "claude-opus5": "✳️",
    "claude-haiku4.5": "✳️",
    "claude-fable5": "✳️",
    # OpenAI
    "gpt-6-astra": "⚙",
    "gpt-5.6-sol": "⚙",
    "gpt-5.6-terra": "⚙",
    "gpt-5.6-luna": "⚙",
    "gpt-5.2": "⚙",
    "gpt-5.4": "⚙",
    "gpt-5.4mini": "⚙",
    "gpt-5.4nano": "⚙",
    "gpt-5.5": "⚙",
    "gpt-6-astra": "⚙",
    # Google
    "gemini-3flash": "✦",
    "gemini-3-flash": "✦",
    "gemini-3.1pro": "✦",
    "gemini-3.1-pro": "✦",
    "gemini-3.5flash": "✦",
    "gemini-2.5flash": "✦",
    # xAI
    "grok-4.3": "◐",
    "grok-4.5": "◐",
    "grok-build0.1": "◐",
    # Other
    "minimax-m2.5": "◈",
    "kimi-2.6": "🌙",
    "kimi-2.7": "🌙",
    "kimi-2.7-code": "🌙",
    "kimi-k2.7": "🌙",
    "kimi-k2.7-code": "🌙",
    "kimi-3": "🌙",
    "kimi-k3": "🌙",
    "deepseek-v4pro": "🔷",
    "glm-5.2": "◆",

    # Backend Model IDs
    "almond-croissant-low": "✳️",
    "angel-cake-high": "✳️",
    "avocado-froyo-medium": "✳️",
    "apricot-sorbet-high": "✳️",
    "ambrosia-tart-high": "✳️",
    "agave-flan": "✳️",
    "anthropic-haiku-4.5": "✳️",
    "acai-budino-high": "✳️",
    "orlando-quinn": "⚙",
    "orange-mousse": "⚙",
    "orchid-muffin": "⚙",
    "olive-jellyroll": "⚙",
    "oatmeal-cookie": "⚙",
    "oval-kumquat-medium": "⚙",
    "oregon-grape-medium": "⚙",
    "otaheite-apple-medium": "⚙",
    "opal-quince-medium": "⚙",
    "orlando-quinn": "⚙",
    "gingerbread": "✦",
    "galette-medium-thinking": "✦",
    "vertex-gemini-3.5-flash": "✦",
    "vertex-gemini-2.5-flash": "✦",
    "xigua-mochi-medium": "◐",
    "strawberry-whoopiepie": "◐",
    "xinomavro-cake": "◐",
    "fireworks-minimax-m2.5": "◈",
    "fireworks-kimi-k2.6": "🌙",
    "fireworks-kimi-k2.7": "🌙",
    "fireworks-kimi-k3": "🌙",
    "baseten-deepseek-v4-pro": "🔷",
    "baseten-glm-5.2": "◆",
}

# Legacy concrete-model fallback used by the static registry. It is not the
# default model-selection policy for new chat requests.
DEFAULT_MODEL = "terra"
DEFAULT_CHAT_REQUEST_MODEL = "auto"


def _normalize_registry_model_name(model_name: str) -> str:
    return normalize_model_lookup_key(model_name)


def is_auto_model_selection(model_name: str | None) -> bool:
    """Auto is a selection policy, never a concrete model registry alias."""
    return _normalize_registry_model_name(str(model_name or "")) == "auto"


def get_notion_model(model_name: str) -> str:
    normalized_name = get_standard_model(model_name)
    return MODEL_MAP.get(normalized_name, MODEL_MAP[DEFAULT_MODEL])


# Notion's public model metadata currently advertises the newer Gemini models
# through workflow/custom-agent capable routes. Keeping them on markdown-chat
# causes Notion upstream 502 responses.
MARKDOWN_CHAT_MODELS: set[str] = {
}


def is_gemini_model(model_name: str) -> bool:
    """Return whether the model belongs to the Gemini family."""
    standard_name = get_standard_model(model_name)
    if standard_name.startswith("gemini-"):
        return True
    notion_model = get_notion_model(standard_name)
    return notion_model.startswith("vertex-") or notion_model.startswith("galette-")


def get_thread_type(model_name: str) -> str:
    """
    Resolve the Notion thread type for a model.
    Only vertex-prefixed models use markdown-chat; all other models use workflow.
    """
    if is_auto_model_selection(model_name):
        return "workflow"
    standard_name = get_standard_model(model_name)
    notion_model = get_notion_model(standard_name)
    if notion_model in MARKDOWN_CHAT_MODELS:
        return "markdown-chat"
    return "workflow"


def get_standard_model(model_name: str) -> str:
    model_name = _normalize_registry_model_name(model_name)
    if not model_name:
        return DEFAULT_MODEL
    if model_name in NOTION_MODEL_REVERSE_MAP:
        return NOTION_MODEL_REVERSE_MAP[model_name]
    if model_name in MODEL_MAP:
        return model_name
    return DEFAULT_MODEL


def get_model_route_resolution(model_name: str) -> dict[str, object]:
    """Describe logical model selection separately from the concrete Notion route."""

    if is_auto_model_selection(model_name):
        return {
            "requested_model": "auto",
            "canonical_model": "auto",
            "resolved_model": "",
            "public_model": "auto",
            "display_name": "Auto (Notion-selected)",
            "resolution_kind": "provider_auto",
            "is_alias": False,
            "wire_model_field": "omitted",
        }
    requested = _normalize_registry_model_name(model_name) or DEFAULT_MODEL
    configured = requested in MODEL_MAP or requested in NOTION_MODEL_REVERSE_MAP
    canonical_model = get_standard_model(requested)
    resolved_model = get_notion_model(requested)
    public_model = NOTION_MODEL_REVERSE_MAP.get(resolved_model, canonical_model)
    if not configured:
        resolution_kind = "default_fallback"
    elif requested != resolved_model:
        resolution_kind = "configured_alias"
    else:
        resolution_kind = "direct_route"
    return {
        "requested_model": requested,
        "canonical_model": canonical_model,
        "resolved_model": resolved_model,
        "public_model": public_model,
        "display_name": get_display_name(public_model),
        "resolution_kind": resolution_kind,
        "is_alias": resolution_kind == "configured_alias",
    }


def list_available_models() -> list[str]:
    """Return one canonical selectable ID per underlying Notion model."""
    return list(EXPOSED_MODEL_IDS)


def get_model_metadata(model_name: str) -> dict[str, object]:
    """Return canonical model metadata without exposing compatibility aliases as models."""
    notion_model = get_notion_model(model_name)
    public_name = NOTION_MODEL_REVERSE_MAP.get(notion_model, DEFAULT_MODEL)

    if notion_model.startswith("fireworks-"):
        upstream_host = "fireworks"
    elif notion_model.startswith("baseten-"):
        upstream_host = "baseten"
    elif notion_model.startswith("vertex-"):
        upstream_host = "vertex"
    else:
        upstream_host = "notion"

    aliases = [
        alias
        for alias, target in MODEL_MAP.items()
        if target == notion_model and alias != notion_model
    ]

    is_disabled = notion_model in STATIC_DISABLED_MODEL_IDS
    return {
        "canonical_id": notion_model,
        "public_name": public_name,
        "display_name": DISPLAY_NAMES.get(notion_model, DISPLAY_NAMES.get(public_name, public_name)),
        "model_family": MODEL_FAMILIES.get(notion_model, "unknown"),
        "display_group": MODEL_DISPLAY_GROUPS.get(notion_model, ""),
        "model_card_attributes": MODEL_CARD_ATTRIBUTES.get(notion_model),
        "is_disabled": is_disabled,
        "disabled_reason": "trial_not_allowed" if is_disabled else "",
        "transport": "notion2api",
        "upstream_host": upstream_host,
        "aliases": aliases,
    }


def is_static_disabled_model(model_name: str) -> bool:
    normalized_name = _normalize_registry_model_name(model_name)
    if not normalized_name:
        return False
    if normalized_name in NOTION_MODEL_REVERSE_MAP:
        notion_model = normalized_name
    elif normalized_name in MODEL_MAP:
        notion_model = MODEL_MAP[normalized_name]
    else:
        return False
    return notion_model in STATIC_DISABLED_MODEL_IDS


def is_supported_model(model_name: str) -> bool:
    normalized_name = _normalize_registry_model_name(model_name)
    if not normalized_name or normalized_name not in MODEL_MAP:
        return False
    return not is_static_disabled_model(normalized_name)


def get_display_name(model_name: str) -> str:
    standard_name = get_standard_model(model_name)
    notion_model = get_notion_model(standard_name)
    public_name = NOTION_MODEL_REVERSE_MAP.get(notion_model, standard_name)
    return DISPLAY_NAMES.get(
        standard_name,
        DISPLAY_NAMES.get(notion_model, DISPLAY_NAMES.get(public_name, public_name)),
    )


def get_model_icon(model_name: str) -> str:
    standard_name = get_standard_model(model_name)
    notion_model = get_notion_model(standard_name)
    public_name = NOTION_MODEL_REVERSE_MAP.get(notion_model, standard_name)
    return MODEL_ICONS.get(
        standard_name,
        MODEL_ICONS.get(notion_model, MODEL_ICONS.get(public_name, "")),
    )


_RESTRICTED_MODELS_CACHE: dict[str, tuple[float, set[str]]] = {}
_RESTRICTED_MODELS_LOCKS: dict[str, threading.Lock] = {}
_RESTRICTED_MODELS_LOCK_GUARD = threading.Lock()
_SHARED_RESTRICTION_CACHE = ModelRestrictionCache()
_RESTRICTION_CACHE_OWNER = f"{os.getpid()}:{uuid.uuid4().hex}"


def _restriction_cache_ttl_seconds() -> float:
    try:
        return max(1.0, float(os.getenv("NOTION_MODEL_RESTRICTION_CACHE_TTL_SECONDS", "300")))
    except (TypeError, ValueError):
        return 300.0


def _restriction_refresh_wait_seconds() -> float:
    try:
        return max(0.1, float(os.getenv("NOTION_MODEL_RESTRICTION_REFRESH_WAIT_SECONDS", "10")))
    except (TypeError, ValueError):
        return 10.0


def _restriction_lock(space_id: str) -> threading.Lock:
    with _RESTRICTED_MODELS_LOCK_GUARD:
        return _RESTRICTED_MODELS_LOCKS.setdefault(space_id, threading.Lock())


def _restricted_models_from_picker_config(config: dict) -> set[str]:
    restricted: set[str] = set()
    for item in config.get("restrictedAccessModelsInPickerConfig", []):
        codename = item.get("codename") if isinstance(item, dict) else None
        if codename:
            restricted.add(str(codename))
    for item in config.get("models", []):
        if not isinstance(item, dict) or not item.get("isDisabled"):
            continue
        model_name = item.get("model") if item.get("disabledReason") else None
        codename = item.get("restrictedAccessModelCodename")
        if model_name:
            restricted.add(str(model_name))
        if codename:
            restricted.add(str(codename))
    return restricted


def _shared_restricted_models(space_id: str, *, allow_stale: bool = False) -> set[str] | None:
    cached = _SHARED_RESTRICTION_CACHE.get(space_id, allow_stale=allow_stale)
    if not cached:
        return None
    payload = cached.get("payload") if isinstance(cached, dict) else None
    values = payload.get("restricted_models") if isinstance(payload, dict) else None
    if not isinstance(values, list):
        return None
    return {str(value) for value in values if str(value)}


def get_restricted_models_for_space(client) -> set[str]:
    now = time.time()
    space_id = str(client.space_id or "").strip()
    if not space_id:
        raise ValueError("Notion workspace id is unavailable for model restriction lookup")
    # Notion model availability is workspace-global. Account rotation affects
    # capacity and continuity, not the catalog or restriction contract.
    cache_key = f"model-restrictions:v2:{space_id}"
    ttl_seconds = _restriction_cache_ttl_seconds()
    local = _RESTRICTED_MODELS_CACHE.get(cache_key)
    if local and now - local[0] < ttl_seconds:
        return set(local[1])

    with _restriction_lock(cache_key):
        now = time.time()
        local = _RESTRICTED_MODELS_CACHE.get(cache_key)
        if local and now - local[0] < ttl_seconds:
            return set(local[1])
        shared = _shared_restricted_models(cache_key)
        if shared is not None:
            _RESTRICTED_MODELS_CACHE[cache_key] = (now, shared)
            return set(shared)

        stale = (
            set(local[1])
            if local
            else (_shared_restricted_models(cache_key, allow_stale=True) or set())
        )
        deadline = time.monotonic() + _restriction_refresh_wait_seconds()
        while True:
            lease_token = _SHARED_RESTRICTION_CACHE.claim_refresh(
                cache_key,
                owner_id=_RESTRICTION_CACHE_OWNER,
                lease_seconds=max(5.0, _restriction_refresh_wait_seconds()),
            )
            if lease_token:
                try:
                    restricted = _restricted_models_from_picker_config(
                        client.get_ai_model_picker_config()
                    )
                    stored = _SHARED_RESTRICTION_CACHE.store(
                        cache_key,
                        {"restricted_models": sorted(restricted)},
                        lease_token=lease_token,
                        ttl_seconds=ttl_seconds,
                    )
                    if not stored:
                        shared = _shared_restricted_models(cache_key)
                        return set(shared if shared is not None else stale)
                    _RESTRICTED_MODELS_CACHE[cache_key] = (
                        time.time(),
                        restricted,
                    )
                    return set(restricted)
                except Exception as exc:
                    _SHARED_RESTRICTION_CACHE.release_refresh(
                        cache_key, lease_token=lease_token
                    )
                    logger.warning(
                        "Failed to fetch restricted models for "
                        f"space/account {cache_key}: {exc}"
                    )
                    return stale

            shared = _shared_restricted_models(cache_key)
            if shared is not None:
                _RESTRICTED_MODELS_CACHE[cache_key] = (time.time(), shared)
                return set(shared)
            if time.monotonic() >= deadline:
                logger.warning(
                    "Timed out waiting for restricted model refresh for "
                    f"space/account {cache_key}"
                )
                return stale
            time.sleep(0.05)

def list_available_models_for_request(request) -> list[str]:
    try:
        pool = request.app.state.account_pool
        client = pool.get_client(wait_if_cooling=False)
        restricted = get_restricted_models_for_space(client)
    except Exception:
        restricted = set()

    filtered = []
    for model_id in EXPOSED_MODEL_IDS:
        notion_model = get_notion_model(model_id)
        if notion_model in restricted or model_id in restricted:
            continue
        filtered.append(model_id)
    return filtered


def _static_catalog_records() -> list[dict[str, object]]:
    records: list[dict[str, object]] = []
    for canonical_id in NOTION_MODEL_REVERSE_MAP:
        metadata = get_model_metadata(canonical_id)
        records.append(
            {
                **metadata,
                "model_provider": metadata["model_family"],
                "supported_reasoning_efforts": [],
                "default_reasoning_effort": "",
                "is_disabled_only_by_disaster_recovery": False,
                "is_approaching_rate_limit": False,
                "routes": {
                    "workflow": {
                        "final_model_name": canonical_id,
                        "beta": False,
                        "supported": get_thread_type(canonical_id) == "workflow",
                    },
                    "custom_agent": {
                        "final_model_name": "",
                        "beta": False,
                        "supported": False,
                    },
                    "agent_service": {
                        "final_model_name": "",
                        "beta": False,
                        "supported": False,
                    },
                },
                "metadata_source": "static_fallback",
            }
        )
    return records


def _upstream_host_for_route(canonical_id: str) -> str:
    if canonical_id.startswith("fireworks-"):
        return "fireworks"
    if canonical_id.startswith("baseten-"):
        return "baseten"
    if canonical_id.startswith("vertex-"):
        return "vertex"
    return "notion"


def _enrich_catalog_envelope(envelope: CatalogEnvelope) -> CatalogEnvelope:
    catalog_ids = {
        str(raw.get("canonical_id") or "").strip()
        for raw in envelope.snapshot.get("models", [])
        if isinstance(raw, dict) and str(raw.get("canonical_id") or "").strip()
    }
    active_aliases: dict[str, str] = {}
    if envelope.source != "curated_ui":
        for alias, target in MODEL_MAP.items():
            key = _normalize_registry_model_name(alias)
            if not key or target not in catalog_ids:
                continue
            existing = active_aliases.get(key)
            if (
                envelope.source == "user_accepted_cache"
                and existing is not None
                and existing != target
            ):
                raise ModelCatalogUnavailable(
                    "The accepted model catalog has conflicting static aliases."
                )
            active_aliases[key] = target
    unavailable_aliases = {
        _normalize_registry_model_name(alias): target
        for alias, target in MODEL_MAP.items()
        if (envelope.source == "curated_ui" or target not in catalog_ids)
        and _normalize_registry_model_name(alias)
    }

    enriched_models: list[dict[str, object]] = []
    for raw in envelope.snapshot.get("models", []):
        if not isinstance(raw, dict):
            continue
        canonical_id = str(raw.get("canonical_id") or "").strip()
        known_static = canonical_id in NOTION_MODEL_REVERSE_MAP
        static = (
            get_model_metadata(canonical_id)
            if known_static and envelope.source != "curated_ui"
            else {}
        )
        public_name = (
            str(raw.get("public_name") or canonical_id)
            if envelope.source == "curated_ui"
            else NOTION_MODEL_REVERSE_MAP.get(canonical_id, canonical_id)
        )
        aliases = [
            alias
            for alias, target in active_aliases.items()
            if target == canonical_id and alias != canonical_id
        ]
        enriched_models.append(
            {
                **static,
                **raw,
                "canonical_id": canonical_id,
                "public_name": public_name,
                "aliases": aliases,
                "transport": "notion2api",
                "upstream_host": (
                    "" if envelope.source == "curated_ui"
                    else _upstream_host_for_route(canonical_id)
                ),
                "metadata_source": (
                    raw.get("metadata_source") if envelope.source == "curated_ui"
                    else envelope.source
                ),
            }
        )
    if envelope.source == "user_accepted_cache":
        # A request can match any of these keys. Every normalized key must
        # resolve unambiguously to one canonical ID, regardless of record order.
        key_owners: dict[str, str] = {}
        for model in enriched_models:
            canonical_id = str(model["canonical_id"])
            labels = [
                canonical_id,
                model.get("public_name"),
                model.get("display_name"),
                *(model.get("aliases") or []),
            ]
            for label in labels:
                key = normalize_model_lookup_key(str(label or ""))
                if not key:
                    continue
                owner = key_owners.setdefault(key, canonical_id)
                if owner != canonical_id:
                    raise ModelCatalogUnavailable(
                        "The accepted catalog has conflicting model lookup keys."
                    )
        for alias, target in active_aliases.items():
            if key_owners.get(alias, target) != target:
                raise ModelCatalogUnavailable(
                    "The accepted catalog has conflicting static alias targets."
                )
    snapshot = dict(envelope.snapshot)
    snapshot["models"] = enriched_models
    snapshot["alias_reconciliation"] = {
        "configured_alias_count": len(MODEL_MAP),
        "active_alias_count": len(active_aliases),
        "unavailable_alias_count": len(unavailable_aliases),
        "active_aliases": active_aliases,
        "unavailable_aliases": unavailable_aliases,
    }
    return CatalogEnvelope(
        snapshot=snapshot,
        source=envelope.source,
        fetched_at=envelope.fetched_at,
        expires_at=envelope.expires_at,
        age_seconds=envelope.age_seconds,
        stale=envelope.stale,
        upstream_error=envelope.upstream_error,
        stale_policy_exceeded=envelope.stale_policy_exceeded,
        upstream_model_selection_restricted=(
            envelope.upstream_model_selection_restricted
        ),
    )


def get_model_catalog_for_client(
    client,
    *,
    allow_static_fallback: bool = False,
    source_override: str | None = None,
) -> CatalogEnvelope:
    catalog_source = get_model_catalog_source(source_override)
    if catalog_source == "curated_ui":
        # Never present one workspace's UI observations in another workspace.
        space_id = str(getattr(client, "space_id", "") or "").replace("-", "").casefold()
        expected_id = SANITY_MONKEY.contract.workspace_id.replace("-", "").casefold()
        if WORKSPACE_KEY != SANITY_MONKEY.key or space_id != expected_id:
            raise ModelCatalogUnavailable(
                "The independent model catalog is not verified for this workspace."
            )
        envelope = curated_ui_envelope(_static_catalog_records())
    elif catalog_source == "accepted_cache":
        # User acceptance is pinned to one known snapshot in one workspace.
        space_id = str(getattr(client, "space_id", "") or "").replace("-", "").casefold()
        expected_id = SANITY_MONKEY.contract.workspace_id.replace("-", "").casefold()
        if space_id != expected_id:
            raise ModelCatalogUnavailable(
                "The user-accepted cached models are not approved for this workspace."
            )
        service = ModelCatalogService(_SHARED_RESTRICTION_CACHE)
        envelope = service.get_accepted_cache(
            client,
            expected_sha256=ACCEPTED_CACHE_SHA256,
            expected_model_count=ACCEPTED_CACHE_MODEL_COUNT,
        )
    elif catalog_source == "notion_picker":
        service = ModelCatalogService(_SHARED_RESTRICTION_CACHE)
        envelope = service.get(
            client,
            allow_static_fallback=allow_static_fallback,
            static_records=_static_catalog_records(),
        )
    else:
        raise ModelCatalogUnavailable("Unrecognized model catalog source configuration.")
    return _enrich_catalog_envelope(envelope)


def list_model_metadata_for_request(request) -> tuple[list[dict[str, object]], dict[str, object]]:
    pool = request.app.state.account_pool
    discovery_source = os.getenv("NOTION_MODEL_CATALOG_DISCOVERY_SOURCE", "").strip()
    catalog_source = get_model_catalog_source(discovery_source or None)
    # Static / accepted catalog reads use a non-routing metadata client;
    # neither account rotation nor picker calls are needed for those sources.
    client = (
        pool.get_metadata_client()
        if catalog_source in {"curated_ui", "accepted_cache"}
        else pool.get_client(wait_if_cooling=False)
    )
    envelope = get_model_catalog_for_client(
        client, allow_static_fallback=True, source_override=catalog_source
    )
    receipt = envelope.receipt()
    if envelope.source == "user_accepted_cache":
        receipt.update({
            "catalog_acceptance_date": ACCEPTED_CACHE_DATE,
            "catalog_authority": "user_accepted_exact_cached_inventory",
            "catalog_workspace": SANITY_MONKEY.key,
            "catalog_accepted_model_count": ACCEPTED_CACHE_MODEL_COUNT,
        })
    if envelope.source == "curated_ui":
        receipt.update({
            "catalog_authority": "workspace_ui_display_evidence_only",
            "catalog_observed_on": envelope.snapshot.get("catalog_observed_on"),
            "catalog_workspace": envelope.snapshot.get("workspace_key"),
            "catalog_routes_verified": False,
            "catalog_model_selection_restricted": None,
            "catalog_visible_model_count": len(envelope.snapshot.get("models") or []),
            "catalog_unverified_route_count": sum(
                not bool(item.get("route_verified"))
                for item in envelope.snapshot.get("models", [])
                if isinstance(item, dict)
            ),
        })
    alias_state = envelope.snapshot.get("alias_reconciliation")
    if isinstance(alias_state, dict):
        unavailable = alias_state.get("unavailable_aliases")
        receipt["alias_reconciliation"] = {
            "configured_alias_count": int(
                alias_state.get("configured_alias_count") or 0
            ),
            "active_alias_count": int(alias_state.get("active_alias_count") or 0),
            "unavailable_alias_count": int(
                alias_state.get("unavailable_alias_count") or 0
            ),
            "unavailable_aliases": sorted(
                unavailable if isinstance(unavailable, dict) else {}
            ),
        }
    return list(envelope.snapshot.get("models", [])), receipt


def _catalog_model_for_request(
    snapshot: dict[str, object], requested_model: str
) -> dict[str, object] | None:
    requested_key = _normalize_registry_model_name(requested_model)
    if not requested_key:
        return None
    models = [
        model
        for model in snapshot.get("models", [])
        if isinstance(model, dict)
    ]
    catalog_ids = {
        str(model.get("canonical_id") or "").strip()
        for model in models
        if str(model.get("canonical_id") or "").strip()
    }
    alias_state = snapshot.get("alias_reconciliation")
    active_aliases = (
        alias_state.get("active_aliases")
        if isinstance(alias_state, dict)
        and isinstance(alias_state.get("active_aliases"), dict)
        else {
            alias: target
            for alias, target in MODEL_MAP.items()
            if target in catalog_ids
        }
    )
    mapped_id = active_aliases.get(requested_key)
    if mapped_id:
        return model_by_id(snapshot, str(mapped_id))
    for model in models:
        candidates = {
            _normalize_registry_model_name(str(model.get("canonical_id") or "")),
            _normalize_registry_model_name(str(model.get("public_name") or "")),
            _normalize_registry_model_name(str(model.get("display_name") or "")),
        }
        candidates.update(
            _normalize_registry_model_name(str(alias))
            for alias in (model.get("aliases") or [])
        )
        if requested_key in candidates:
            return model
    return None


def resolve_model_selection(
    client,
    requested_model: str,
    requested_reasoning_effort: str | None = None,
    *,
    surface: str = "workflow",
) -> dict[str, object]:
    allow_static = str(
        os.getenv("NOTION_MODEL_CATALOG_ALLOW_STATIC_SELECTION", "")
    ).strip().lower() in {"1", "true", "yes", "on"}
    envelope = get_model_catalog_for_client(
        client, allow_static_fallback=allow_static
    )
    # An expired fallback is useful for listing historical model metadata,
    # not as an assertion that a model is still selectable on this workspace.
    if envelope.stale_policy_exceeded and envelope.source != "user_accepted_cache":
        if envelope.source == "curated_ui":
            raise ModelCatalogUnavailable(
                "The independent model-picker evidence needs revalidation."
            )
        raise ModelCatalogUnavailable(
            "The last-known-good model catalog exceeds its freshness policy; "
            "model selection requires a successful authoritative refresh."
        )
    model = _catalog_model_for_request(envelope.snapshot, requested_model)
    if model is None:
        catalog_label = (
            "independent workspace model catalog"
            if envelope.source == "curated_ui"
            else "user-accepted cached model catalog"
            if envelope.source == "user_accepted_cache"
            else "authoritative Notion model catalog"
        )
        raise ModelSelectionError(
            f"Model '{requested_model}' is not present in the {catalog_label}.",
            code="model_not_available",
            param="model",
        )
    canonical_id = str(model.get("canonical_id") or "")
    if bool(model.get("is_disabled")):
        reason = str(model.get("disabled_reason") or "model_disabled")
        message = (
            f"Model '{requested_model}' is restricted by workspace picker: {reason}."
            if envelope.source == "curated_ui"
            else f"Model '{requested_model}' is disabled by Notion policy: {reason}."
        )
        raise ModelSelectionError(
            message,
            code="model_disabled",
            param="model",
        )
    if envelope.source == "curated_ui" and not bool(model.get("route_verified")):
        raise ModelSelectionError(
            f"Model '{requested_model}' is visible but its provider route is not independently verified.",
            code="model_route_unverified",
            param="model",
        )
    routes = model.get("routes") if isinstance(model.get("routes"), dict) else {}
    route = routes.get(surface) if isinstance(routes, dict) else None
    if surface and (not isinstance(route, dict) or not bool(route.get("supported"))):
        raise ModelSelectionError(
            f"Model '{requested_model}' is unavailable on the '{surface}' surface.",
            code="model_surface_not_supported",
            param="model",
        )
    effort = resolve_reasoning_effort(model, requested_reasoning_effort)
    return {
        "requested_model": requested_model,
        "canonical_id": canonical_id,
        "public_name": model.get("public_name") or canonical_id,
        "surface": surface,
        "outbound_final_model_name": (
            str(route.get("final_model_name") or "") if isinstance(route, dict)
            else ""
        ),
        "model_metadata": model,
        **effort,
        **envelope.receipt(),
    }
