"""Production-grade scalable rule engine"""

from .config import Config
from .scalable_engine import ScalableRuleEngine


class RuleEngine(ScalableRuleEngine):
    """Production rule engine - delegates to scalable implementation"""
    pass