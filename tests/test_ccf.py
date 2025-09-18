#!/usr/bin/env python3
"""Test CCF rules only"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rule_engine import RuleEngine, Config


def main():
    """Test CCF rules"""
    config = Config(
        input_path="input_data/loan_data.csv",
        output_path="output_data/ccf_output.csv",
        rules_path="rules/ccf_only_rules.csv"
    )
    
    with RuleEngine(config) as engine:
        result_df = engine.process()
        
        print(f"\nProcessed {result_df.count()} records")
        
        # Show CCF results
        print(f"\nCCF Rule Results:")
        result_df.select("LOAN_ID", "CCF_RULE_CODE", "BASEL3S_CR_CONV_FCTR_RT").show()
        
        # Show rule distribution
        print(f"\nCCF Rule Distribution:")
        result_df.groupBy("CCF_RULE_CODE").count().show()


if __name__ == "__main__":
    main()