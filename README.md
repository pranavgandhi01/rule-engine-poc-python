# Generic Rule Engine

Production-grade rule engine that automatically adapts to any CSV rules without code changes.

## Features

- **Zero Code Changes**: Add new rule groups/rules by editing CSV only
- **Spark Processing**: Handles large datasets with distributed processing
- **Production Ready**: Logging, error handling, configuration management
- **Easy Maintenance**: Clean architecture, minimal dependencies

## Quick Start

```bash
# Install
pip install pyspark pandas

# Run
python main.py
```

## Usage

```python
from rule_engine import RuleEngine, Config

config = Config(
    input_path="data/input.csv",
    output_path="data/output.csv",
    rules_path="rules/rules.csv"
)

with RuleEngine(config) as engine:
    result = engine.process()
```

## Project Structure

```
rule-engine-poc/
├── input_data/           # Input data files
│   └── loan_data.csv    # Sample loan data
├── output_data/         # Generated output files
│   └── processed_loans.csv  # Results after rule processing
├── rules/               # Rule definitions
│   └── rules_clean.csv  # Business rules configuration
├── rule-engine-framework/  # Core framework
│   └── src/            # Source code
├── simple_test.py      # Demo script
├── pyproject.toml      # Poetry configuration
├── requirements.txt    # Pip dependencies
└── README.md          # This file
```

## Dynamic Schema Discovery

The engine automatically discovers input schema from the rules CSV file:

- **Input Columns**: Automatically detected from `Rule_Inputs` column in rules CSV
- **Output Columns**: Original input + new fields from `Pass_Rule_Output` and `Fail_Rule_Output`
- **Supports 200+ Columns**: No hardcoded schema limitations
- **Any Domain**: Works with banking, insurance, retail, or any business domain

### Input Data Requirements

- CSV format with headers
- Contains columns referenced in rules CSV `Rule_Inputs`
- Any number of additional columns (passed through to output)

### Output Data Structure

```
Output = Input Data + Rule Output Fields + Rule Code Fields
```

**Rule Output Fields**: Dynamically created based on rules
**Rule Code Fields**: `{RULE_GROUP}_RULE_CODE` for each rule group

## Rule Processing Logic

Rules are processed sequentially by group:

1. **Dynamic Rule Groups**: Any number of rule groups from CSV
2. **Sequential Processing**: Rules applied in `Sequence` order within each group
3. **Conditional Logic**: Based on `Rule_Logic` column conditions
4. **Pass/Fail Actions**: Different outputs based on condition results
5. **Rule Codes**: Automatic tracking of which rules were applied

### Rule CSV Structure

| Column | Purpose |
|--------|---------|
| Rule_Group | Groups rules (CCF, RW, etc.) |
| Rule_Inputs | Input columns needed (comma-separated) |
| Rule_Logic | Condition to evaluate |
| Pass_Rule_Output | Output field for pass condition |
| Pass_Action_Value | Value to assign on pass |
| Fail_Rule_Output | Output field for fail condition |
| Fail_Action_Value | Value to assign on fail |

## Development

### Code Quality Tools

```bash
# Format code
poetry run black .

# Sort imports
poetry run isort .

# Lint code
poetry run flake8 .

# Type checking
poetry run mypy .
```

### Testing

```bash
# Run tests
poetry run pytest

# Run with coverage
poetry run pytest --cov=rule_engine --cov-report=html
```

### Adding New Rules

1. Edit `rules/rules_clean.csv` to add new rule definitions
2. Update the rule engine logic in `simple_test.py` or the full framework
3. Test with sample data

### Adding New Domains

1. Create new input data format
2. Define domain-specific rules
3. Update schema configurations in `rule-engine-framework/src/config/`

## Production Deployment

For production use, consider:

1. **Scalability**: Use the full PySpark framework in `rule-engine-framework/`
2. **Monitoring**: Add metrics collection and alerting
3. **Data Validation**: Implement comprehensive input validation
4. **Error Handling**: Add robust error handling and recovery
5. **Configuration**: Use environment-specific configurations

## License

MIT License - see LICENSE file for details.