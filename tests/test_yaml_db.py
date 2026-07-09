# tests/test_yaml_db.py
import os
import unittest
import shutil
import tempfile
from app.engine.yaml_parser import YAMLConfigParser
from app.database.data_service import DataService

class TestYAMLDatabaseRefactoring(unittest.TestCase):
    def setUp(self):
        # Create temp config dir
        self.temp_dir = tempfile.mkdtemp()
        self.parser = YAMLConfigParser(config_dir=self.temp_dir)
        
        # Temp sqlite db file
        self.db_fd, self.db_path = tempfile.mkstemp()
        self.db_url = f"sqlite:///{self.db_path}"
        self.data_service = DataService(self.db_url)

    def tearDown(self):
        # Cleanup
        shutil.rmtree(self.temp_dir)
        os.close(self.db_fd)
        if os.path.exists(self.db_path):
            os.remove(self.db_path)

    def test_load_yaml_with_relationships(self):
        # 1. Write mock parent YAML
        parent_yaml = """
name: categories_target
table_name: test_categories
db_schema:
  - name: id
    type: Integer
    primary_key: true
  - name: name
    type: String
"""
        # 2. Write mock child YAML
        child_yaml = """
name: products_target
table_name: test_products
db_schema:
  - name: id
    type: Integer
    primary_key: true
  - name: title
    type: String
  - name: category_id
    type: Integer
    foreign_key: test_categories.id
"""
        
        with open(os.path.join(self.temp_dir, "parent.yaml"), "w") as f:
            f.write(parent_yaml)
        with open(os.path.join(self.temp_dir, "child.yaml"), "w") as f:
            f.write(child_yaml)

        # 3. Load configs
        parent_config = self.parser.load_config("parent")
        child_config = self.parser.load_config("child")

        self.assertEqual(parent_config["table_name"], "test_categories")
        self.assertEqual(child_config["table_name"], "test_products")

        # 4. Create Tables dynamically
        self.data_service.ensure_table_exists(
            parent_config["table_name"], schema=parent_config["db_schema"]
        )
        self.data_service.ensure_table_exists(
            child_config["table_name"], schema=child_config["db_schema"]
        )

        # 5. Verify tables schema
        parent_schema = self.data_service.get_table_schema("test_categories")
        child_schema = self.data_service.get_table_schema("test_products")

        parent_col_names = [col["name"] for col in parent_schema]
        child_col_names = [col["name"] for col in child_schema]

        self.assertIn("id", parent_col_names)
        self.assertIn("name", parent_col_names)
        
        self.assertIn("id", child_col_names)
        self.assertIn("title", child_col_names)
        self.assertIn("category_id", child_col_names)

        # 6. Test Data insertions
        category_data = {"id": 10, "name": "Electronics"}
        product_data = {"id": 100, "title": "Smartphone", "category_id": 10}

        self.data_service.insert_data("test_categories", category_data)
        self.data_service.insert_data("test_products", product_data)

        # Verify items
        cats = self.data_service.get_data("test_categories")
        prods = self.data_service.get_data("test_products")

        self.assertEqual(len(cats), 1)
        self.assertEqual(cats[0]["name"], "Electronics")
        self.assertEqual(len(prods), 1)
        self.assertEqual(prods[0]["category_id"], 10)

if __name__ == "__main__":
    unittest.main()
