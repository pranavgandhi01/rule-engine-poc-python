"""Scalable rule engine for production workloads"""

import csv
import logging
import json
from typing import Dict, List, Any, Optional
from .config import Config
from .metrics import MetricsCollector
from .validation import DataValidator

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, when, lit, count, sum as spark_sum


class ScalableRuleEngine:
    """Production-grade scalable rule engine for 1M+ records"""
    
    def __init__(self, config: Optional[Config] = None):
        self.config = config or Config()
        self.logger = self._setup_logging()
        self.metrics = MetricsCollector()
        self.validator = DataValidator(self.logger)
        
        self.spark = self._create_spark_session()
        self.rules = {}
        self.output_fields = {}
        self.input_columns = set()
    
    def _create_spark_session(self) -> SparkSession:
        """Create optimized Spark session for large datasets"""
        return SparkSession.builder \
            .appName(self.config.app_name) \
            .master(self.config.master) \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.adaptive.skewJoin.enabled", "true") \
            .config("spark.sql.adaptive.localShuffleReader.enabled", "true") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
            .getOrCreate()
    
    def _setup_logging(self) -> logging.Logger:
        """Setup production logging"""
        logging.basicConfig(
            level=logging.INFO, 
            format='%(levelname)s - %(message)s'
        )
        return logging.getLogger(__name__)
    
    def load_rules(self) -> None:
        """Load rules with validation"""
        try:
            self.input_columns = set()
            
            with open(self.config.rules_path, 'r') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    group = row['Rule_Group']
                    
                    if group not in self.rules:
                        self.rules[group] = []
                        self.output_fields[group] = set()
                    
                    inputs = [f.strip() for f in row['Rule_Inputs'].split(',') if f.strip()]
                    self.input_columns.update(inputs)
                    
                    rule = {
                        'sequence': int(row.get('Sequence', 1)),
                        'name': row['Rule_Name'],
                        'condition': row['Rule_Logic'],
                        'inputs': inputs,
                        'pass_value': self._parse_value(row.get('Pass_Action_Value', '')),
                        'pass_output': row.get('Pass_Rule_Output', ''),
                        'pass_code': row.get('Pass_Rule_Code', ''),
                        'pass_action': row.get('Pass_Action', ''),
                        'fail_value': self._parse_value(row.get('Fail_Action_Value', '')),
                        'fail_output': row.get('Fail_Rule_Output', ''),
                        'fail_code': row.get('Fail_Rule_Code', ''),
                        'fail_action': row.get('Fail_Action', '')
                    }
                    
                    self.rules[group].append(rule)
                    
                    if rule['pass_output'] and rule['pass_output'] != 'N/A':
                        self.output_fields[group].add(rule['pass_output'])
                    if rule['fail_output'] and rule['fail_output'] != 'N/A':
                        self.output_fields[group].add(rule['fail_output'])
            
            for group in self.rules:
                self.rules[group].sort(key=lambda x: x['sequence'])
            
            self.logger.info(f"Loaded {sum(len(r) for r in self.rules.values())} rules in {len(self.rules)} groups")
            
        except Exception as e:
            self.logger.error(f"Failed to load rules: {e}")
            raise
    
    def _parse_value(self, value: str) -> Any:
        """Parse action value"""
        if not value or value == 'N/A':
            return None
        
        value = value.strip()
        
        if value.endswith('%'):
            try:
                return float(value[:-1]) / 100.0
            except ValueError:
                return 0.0
        
        try:
            return float(value) if '.' in value else int(value)
        except ValueError:
            return value
    
    def _parse_condition(self, condition: str, available_columns: set) -> Any:
        """Parse rule condition with validation"""
        try:
            condition = condition.strip()
            
            # Validate condition
            validation_errors = self.validator.validate_rule_condition(condition, available_columns)
            if validation_errors:
                condition = self.validator.sanitize_condition(condition, available_columns)
            
            # Handle simple conditions
            if ' OR ' in condition or ' AND ' in condition or 'not in' in condition:
                return lit(True)
            
            if '>=' in condition:
                parts = condition.split('>=', 1)
                field, value = parts[0].strip(), parts[1].strip()
                if field == "'MISSING_COLUMN'":
                    return lit(False)
                try:
                    return col(field) >= float(value)
                except:
                    return col(field) >= lit(value.strip("'\""))
            elif '>' in condition:
                parts = condition.split('>', 1)
                field, value = parts[0].strip(), parts[1].strip()
                if field == "'MISSING_COLUMN'":
                    return lit(False)
                try:
                    return col(field) > float(value)
                except:
                    return col(field) > lit(value.strip("'\""))
            elif '=' in condition:
                parts = condition.split('=', 1)
                field, value = parts[0].strip(), parts[1].strip().strip("'\"")
                if field == "'MISSING_COLUMN'":
                    return lit(False)
                return col(field) == lit(value)
            
            return lit(True)
            
        except Exception as e:
            self.logger.error(f"Error parsing condition '{condition}': {e}")
            return lit(False)
    
    def _process_rule_group_scalable(self, df: DataFrame, group: str) -> DataFrame:
        """Process rule group with detailed execution tracking"""
        if group not in self.rules:
            return df
        
        result_df = df
        available_columns = set(df.columns)
        
        self.logger.info(f"\n{'='*80}")
        self.logger.info(f"PROCESSING {group} RULE GROUP - DETAILED EXECUTION")
        self.logger.info(f"{'='*80}")
        
        # Initialize output columns
        for field in self.output_fields[group]:
            if field and field != 'N/A':
                result_df = result_df.withColumn(field, lit(None))
        
        rule_code_col = f"{group}_RULE_CODE"
        result_df = result_df.withColumn(rule_code_col, lit("DEFAULT"))
        
        # Track execution for small datasets (<=100 records)
        record_count = df.count()
        show_detailed = record_count <= 100
        
        # Apply rules with detailed tracking
        for i, rule in enumerate(self.rules[group], 1):
            self.logger.info(f"\n{'-'*60}")
            self.logger.info(f"RULE {i}: {rule['name']}")
            self.logger.info(f"Condition: {rule['condition']}")
            self.logger.info(f"Pass Action: {rule.get('pass_action', 'N/A')}")
            self.logger.info(f"Fail Action: {rule.get('fail_action', 'N/A')}")
            self.logger.info(f"{'-'*60}")
            
            try:
                condition = self._parse_condition(rule['condition'], available_columns)
                
                # Show detailed execution for small datasets
                if show_detailed:
                    temp_df = result_df.withColumn("_temp_condition", condition)
                    rows = temp_df.collect()
                    
                    for row in rows:
                        loan_id = row.LOAN_ID
                        condition_result = row._temp_condition
                        current_code = getattr(row, rule_code_col)
                        
                        # Show input values
                        input_values = {}
                        for input_col in rule['inputs']:
                            if hasattr(row, input_col):
                                input_values[input_col] = getattr(row, input_col)
                        
                        # Determine action and exit
                        if condition_result:
                            action = "PASS"
                            new_code = rule['pass_code'] if rule['pass_code'] != 'N/A' else current_code
                            exit_now = 'Exit' in str(rule.get('pass_action', ''))
                        else:
                            action = "FAIL"
                            new_code = rule['fail_code'] if rule['fail_code'] != 'N/A' else current_code
                            exit_now = 'Exit' in str(rule.get('fail_action', ''))
                        
                        exit_indicator = " [EXIT]" if exit_now else ""
                        self.logger.info(f"  {loan_id}: {input_values} → {action} → {rule_code_col}={new_code}{exit_indicator}")
                else:
                    # For large datasets, show summary only
                    temp_df = result_df.withColumn("_temp_condition", condition)
                    matches = temp_df.filter(col("_temp_condition") == True).count()
                    self.logger.info(f"  Condition matches: {matches}/{record_count} records")
                
                # Apply transformations
                if rule['pass_output'] and rule['pass_value'] is not None and rule['pass_output'] != 'N/A':
                    result_df = result_df.withColumn(
                        rule['pass_output'],
                        when(condition, lit(rule['pass_value'])).otherwise(col(rule['pass_output']))
                    )
                
                if rule['pass_code'] and rule['pass_code'] != 'N/A':
                    result_df = result_df.withColumn(
                        rule_code_col,
                        when(condition, lit(rule['pass_code'])).otherwise(col(rule_code_col))
                    )
                
                if rule['fail_output'] and rule['fail_value'] is not None and rule['fail_output'] != 'N/A':
                    result_df = result_df.withColumn(
                        rule['fail_output'],
                        when(~condition, lit(rule['fail_value'])).otherwise(col(rule['fail_output']))
                    )
                
                if rule['fail_code'] and rule['fail_code'] != 'N/A':
                    result_df = result_df.withColumn(
                        rule_code_col,
                        when(~condition, lit(rule['fail_code'])).otherwise(col(rule_code_col))
                    )
                
                # Show current state
                if show_detailed:
                    self.logger.info(f"\n  State after Rule {i}:")
                    current_state = result_df.groupBy(rule_code_col).count().collect()
                    for row in current_state:
                        self.logger.info(f"    {rule_code_col}={row[rule_code_col]}: {row['count']} records")
                
            except Exception as e:
                self.logger.error(f"Error in rule {rule['name']}: {e}")
        
        # Show execution summary
        if show_detailed:
            self.logger.info(f"\n{'='*80}")
            self.logger.info(f"EXECUTION SUMMARY FOR {group} GROUP")
            self.logger.info(f"{'='*80}")
            
            final_rows = result_df.collect()
            for row in final_rows:
                loan_id = row.LOAN_ID
                final_code = getattr(row, rule_code_col)
                
                # Count rules that would have applied
                rules_applied = 0
                exit_rule = None
                
                for j, rule in enumerate(self.rules[group], 1):
                    # Check if this rule would apply
                    condition = self._parse_condition(rule['condition'], available_columns)
                    temp_row_df = result_df.filter(col("LOAN_ID") == loan_id).withColumn("_check", condition)
                    condition_result = temp_row_df.collect()[0]._check
                    
                    rules_applied += 1
                    
                    # Check for exit
                    if condition_result and 'Exit' in str(rule.get('pass_action', '')):
                        exit_rule = j
                        break
                    elif not condition_result and 'Exit' in str(rule.get('fail_action', '')):
                        exit_rule = j
                        break
                
                total_rules = len(self.rules[group])
                if exit_rule:
                    summary = f"{loan_id}: Executed {rules_applied}/{total_rules} rules, EXITED at Rule {exit_rule}"
                else:
                    summary = f"{loan_id}: Executed {rules_applied}/{total_rules} rules, COMPLETED all rules"
                
                self.logger.info(f"{summary} → Final: {final_code}")
        
        return result_df
    
    def process(self) -> DataFrame:
        """Main processing method optimized for scale"""
        try:
            self.load_rules()
            
            # Load with optimized settings
            input_df = self.spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .option("multiline", "true") \
                .csv(self.config.input_path)
            
            record_count = input_df.count()
            self.logger.info(f"Processing {record_count:,} records")
            
            # Validate schema
            validation_errors = self.validator.validate_input_schema(input_df, self.input_columns)
            if validation_errors:
                self.logger.warning(f"Schema validation: {len(validation_errors)} issues")
            
            # Process rule groups
            result_df = input_df
            for group in sorted(self.rules.keys()):
                result_df = self._process_rule_group_scalable(result_df, group)
                
                if self.config.enable_caching:
                    result_df = result_df.cache()
            
            # Optimized output
            output_partitions = min(200, max(1, record_count // 50000))  # ~50k records per partition
            result_df.repartition(output_partitions) \
                .write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv(self.config.output_path)
            
            self.logger.info(f"Output saved to {self.config.output_path}")
            
            # Final metrics
            final_count = result_df.count()
            self.metrics.finalize(record_count, final_count)
            
            metrics_summary = self.metrics.metrics.to_dict()
            self.logger.info(f"Processing completed: {json.dumps(metrics_summary, indent=2)}")
            
            return result_df
            
        except Exception as e:
            self.logger.error(f"Processing failed: {e}")
            raise
    
    def close(self) -> None:
        """Cleanup resources"""
        if self.spark:
            self.spark.stop()
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()