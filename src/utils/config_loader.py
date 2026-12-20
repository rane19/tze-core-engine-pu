import copy
from contextlib import contextmanager
from pathlib import Path

import yaml


class ConfigHub:
    # 1. Dynamically anchor to the project root directory
    CONFIG_DIR = Path(__file__).resolve().parents[2]

    # 2. Define standard immutable config file paths
    MAIN_YAML_PATH = CONFIG_DIR / "config" /"main_config.yaml"
    SCHEMA_YAML_PATH = CONFIG_DIR / "config" /"schema_config.yaml"
    SCHEMA_GOLD_YAML_PATH = CONFIG_DIR / "config" /"schema_config_gold.yaml"

    # 3. Optional in-memory main config (demo run / rebuild staging). None = read main_config.yaml.
    _main_override: dict | None = None

    @classmethod
    @contextmanager
    def use_main_config(cls, config: dict):
        """Temporarily point every engine at another environment (e.g. demo or staging folders)."""
        previous = cls._main_override
        cls._main_override = copy.deepcopy(config)
        try:
            yield
        finally:
            cls._main_override = previous

    @classmethod
    def get_main_config(cls) -> dict:
        """Safely loads and returns environmental environment variables/paths."""
        if cls._main_override is not None:
            return copy.deepcopy(cls._main_override)
        if not cls.MAIN_YAML_PATH.exists():
            raise FileNotFoundError(f"Missing core configuration file at: {cls.MAIN_YAML_PATH}")
        with open(cls.MAIN_YAML_PATH, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)

    @classmethod
    def get_schema_config(cls) -> dict:
        """Safely loads and returns explicit translation metadata columns."""
        if not cls.SCHEMA_YAML_PATH.exists():
            raise FileNotFoundError(f"Missing schema translation mapping file at: {cls.SCHEMA_YAML_PATH}")
        with open(cls.SCHEMA_YAML_PATH, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)

    @classmethod
    def get_schema_config_gold(cls) -> dict :
        if not cls.SCHEMA_GOLD_YAML_PATH.exists():
            raise FileNotFoundError(f"Missing schema translation mapping file at: {cls.SCHEMA_GOLD_YAML_PATH}")
        with open(cls.SCHEMA_GOLD_YAML_PATH, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)

# class ConfigurationHUB:
#     CONFIG = Path(__file__).resolve().parents[2]
#     CONFIG_PATH = CONFIG / "config" / "schema.yaml"

#     @classmethod
#     def get_gl(cls):
#         if not cls.CONFIG_PATH.exists():
#             raise FileNotFoundError(f'ddd')
#         with open(cls.CONFIG_PATH,"r",encoding="utf-8") as f:
#             return yaml.save_load(f)
