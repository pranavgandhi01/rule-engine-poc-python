#!/usr/bin/env python3
"""Test combined CCF and RW rules"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rule_engine import RuleEngine, Config


def main():
    """Test combined rules"""
    config = Config(
        input_path="input_data/loan_data.csv",
        output_path="output_data/combined_output.csv",
        rules_path="rules/combined_rules.csv"
    )
    
    with RuleEngine(config) as engine:
        result_df = engine.process()
        
        print(f"\nProcessed {result_df.count()} records")
        
        # Show combined results
        print(f"\nCombined Rule Results:")
        result_df.select("LOAN_ID", "CCF_RULE_CODE", "BASEL3S_CR_CONV_FCTR_RT", "RW_RULE_CODE", "BASEL3S_RWA_RT_GOVT").show()
        
        # Show rule distributions
        print(f"\nCCF Rule Distribution:")
        result_df.groupBy("CCF_RULE_CODE").count().show()
        
        print(f"\nRW Rule Distribution:")
        result_df.groupBy("RW_RULE_CODE").count().show()


if __name__ == "__main__":
    main()