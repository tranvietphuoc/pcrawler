# app/engine/yaml_parser.py
import os
import yaml
from typing import Dict, Any, List, Optional
import logging

logger = logging.getLogger(__name__)

class YAMLConfigParser:
    """
    Parses YAML configuration files for crawling strategies and database schemas.
    Supports relationship mapping (foreign keys, one-to-many, many-to-many).
    """

    def __init__(self, config_dir: str = "config/targets"):
        self.config_dir = config_dir
        os.makedirs(self.config_dir, exist_ok=True)

    def load_config(self, target_name: str) -> Dict[str, Any]:
        """
        Load target configuration by name from the config directory.
        e.g., target_name="zalo_oa" -> config/targets/zalo_oa.yaml
        """
        file_path = os.path.join(self.config_dir, f"{target_name}.yaml")
        if not os.path.exists(file_path):
            # Try loading directly if it's an absolute/relative path
            file_path = target_name
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"Config file not found: {target_name}.yaml in {self.config_dir} or {file_path}")

        with open(file_path, "r", encoding="utf-8") as f:
            try:
                config = yaml.safe_load(f)
            except yaml.YAMLError as e:
                logger.error(f"Error parsing YAML file {file_path}: {e}")
                raise

        self._validate_config(config)
        return config

    def _validate_config(self, config: Dict[str, Any]):
        """
        Validates the structure of the YAML configuration.
        """
        required_keys = ["name", "table_name", "db_schema"]
        for key in required_keys:
            if key not in config:
                raise ValueError(f"Missing required key '{key}' in YAML configuration.")

        # Validate db_schema
        if not isinstance(config["db_schema"], list):
            raise ValueError("'db_schema' must be a list of columns.")

        for col in config["db_schema"]:
            if "name" not in col:
                raise ValueError("Each column definition in 'db_schema' must have a 'name'.")
            if "type" not in col:
                col["type"] = "String"  # Default type

        # Validate relationships if present
        if "relationships" in config:
            if not isinstance(config["relationships"], list):
                raise ValueError("'relationships' must be a list of relation definitions.")
            for rel in config["relationships"]:
                if "name" not in rel or "type" not in rel or "target_table" not in rel:
                    raise ValueError("Each relationship must specify 'name', 'type', and 'target_table'.")
                if rel["type"] not in ["one2one", "one2many", "many2one", "many2many"]:
                    raise ValueError(f"Unsupported relationship type: {rel['type']}")
                if rel["type"] == "many2many" and "secondary" not in rel:
                    raise ValueError("Many-to-many relationship requires 'secondary' join table specification.")

    def list_configs(self) -> List[str]:
        """List all target names available in config_dir"""
        if not os.path.exists(self.config_dir):
            return []
        files = os.listdir(self.config_dir)
        return [os.path.splitext(f)[0] for f in files if f.endswith((".yaml", ".yml"))]
