"""Input validation and error handling"""

from typing import Set, List, Dict, Any
from pyspark.sql import DataFrame
import logging


class ValidationError(Exception):
    """Custom validation error"""
    pass


class DataValidator:
    """Validates input data and rules"""
    
    def __init__(self, logger: logging.Logger):
        self.logger = logger
    
    def validate_input_schema(self, df: DataFrame, required_columns: Set[str]) -> List[str]:
        """Validate input data has required columns"""
        errors = []
        available_columns = set(df.columns)
        
        missing_columns = required_columns - available_columns
        if missing_columns:
            for col in missing_columns:
                error = f"Missing required column: {col}"
                errors.append(error)
                self.logger.error(error)
        
        return errors
    
    def validate_rule_condition(self, condition: str, available_columns: Set[str]) -> List[str]:
        """Validate rule condition references valid columns"""
        errors = []
        
        # Extract column references from condition
        referenced_columns = self._extract_column_references(condition)
        
        for col in referenced_columns:
            if col not in available_columns:
                error = f"Rule condition references unknown column: {col}"
                errors.append(error)
        
        return errors
    
    def _extract_column_references(self, condition: str) -> Set[str]:
        """Extract column names from condition string"""
        import re
        
        # Remove quoted strings first
        condition_clean = re.sub(r"'[^']*'", "", condition)
        condition_clean = re.sub(r'"[^"]*"', "", condition_clean)
        
        # Find potential column names (alphanumeric + underscore)
        potential_cols = re.findall(r'\b[A-Z][A-Z0-9_]*\b', condition_clean)
        
        # Filter out common SQL keywords and single letter values
        keywords = {'AND', 'OR', 'NOT', 'IN', 'NULL', 'TRUE', 'FALSE', 'CASE', 'WHEN', 'THEN', 'ELSE', 'END', 'Y', 'N'}
        
        # Also filter out numeric values and short non-column identifiers
        filtered_cols = set()
        for col in potential_cols:
            if col not in keywords and len(col) > 1:
                # Additional check: if it appears after = operator, it's likely a value not a column
                if not re.search(rf'=\s*{re.escape(col)}\b', condition):
                    filtered_cols.add(col)
                # But if it appears before = operator, it's likely a column
                elif re.search(rf'\b{re.escape(col)}\s*=', condition):
                    filtered_cols.add(col)
        
        return filtered_cols
    
    def sanitize_condition(self, condition: str, available_columns: Set[str]) -> str:
        """Sanitize condition by replacing invalid column references"""
        referenced_columns = self._extract_column_references(condition)
        
        for col in referenced_columns:
            if col not in available_columns:
                # Replace with a safe default that won't cause SQL errors
                condition = condition.replace(col, "'MISSING_COLUMN'")
                self.logger.warning(f"Replaced missing column {col} with safe default in condition")
        
        return condition