#!/usr/bin/env python3
"""Main entry point for rule engine"""

import sys
from rule_engine import RuleEngine, Config


def main():
    """Main execution"""
    config = Config.from_env()
    
    # Override from command line args
    if len(sys.argv) > 1:
        config.input_path = sys.argv[1]
    if len(sys.argv) > 2:
        config.output_path = sys.argv[2]
    
    with RuleEngine(config) as engine:
        result_df = engine.process()
        
        # Show summary
        print(f"\nProcessed {result_df.count()} records")
        
        # Show rule results
        for group in engine.rules.keys():
            rule_col = f"{group}_RULE_CODE"
            if rule_col in result_df.columns:
                print(f"\n{group} Rules:")
                result_df.groupBy(rule_col).count().show()


if __name__ == "__main__":
    main()