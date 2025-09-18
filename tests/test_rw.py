#!/usr/bin/env python3
"""Test RW rules only"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rule_engine import RuleEngine, Config


def main():
    """Test RW rules"""
    config = Config(
        input_path="input_data/loan_data.csv",
        output_path="output_data/rw_output.csv",
        rules_path="rules/rw_only_rules.csv"
    )
    
    with RuleEngine(config) as engine:
        result_df = engine.process()
        
        print(f"\nProcessed {result_df.count()} records")
        
        # Show RW results
        print(f"\nRW Rule Results:")
        result_df.select("LOAN_ID", "RW_RULE_CODE", "BASEL3S_RWA_RT_GOVT", "BASEL3S_RWA_RT").show()
        
        # Show rule distribution
        print(f"\nRW Rule Distribution:")
        result_df.groupBy("RW_RULE_CODE").count().show()


if __name__ == "__main__":
    main()