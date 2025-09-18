"""Configuration management"""

from dataclasses import dataclass
from typing import Optional


@dataclass
class Config:
    """Rule engine configuration"""
    
    # Data paths
    input_path: str = "input_data/loan_data.csv"
    output_path: str = "output_data/processed_loans.csv"
    rules_path: str = "rules/rules_clean.csv"
    
    # Processing settings
    batch_size: int = 1000
    enable_caching: bool = True
    
    # Spark settings
    app_name: str = "RuleEngine"
    master: str = "local[*]"
    
    @classmethod
    def from_env(cls) -> 'Config':
        """Create config from environment variables"""
        import os
        return cls(
            input_path=os.getenv('INPUT_PATH', cls.input_path),
            output_path=os.getenv('OUTPUT_PATH', cls.output_path),
            rules_path=os.getenv('RULES_PATH', cls.rules_path),
            batch_size=int(os.getenv('BATCH_SIZE', cls.batch_size)),
            app_name=os.getenv('APP_NAME', cls.app_name),
            master=os.getenv('SPARK_MASTER', cls.master)
        )