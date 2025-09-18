"""Production metrics and monitoring"""

import time
from dataclasses import dataclass, field
from typing import Dict, List, Any, Optional
from collections import defaultdict


@dataclass
class RuleMetrics:
    """Metrics for rule execution"""
    rule_name: str
    group: str
    execution_time_ms: float = 0.0
    records_processed: int = 0
    records_passed: int = 0
    records_failed: int = 0
    error_count: int = 0
    error_messages: List[str] = field(default_factory=list)


@dataclass
class ProcessingMetrics:
    """Overall processing metrics"""
    start_time: float = field(default_factory=time.time)
    end_time: Optional[float] = None
    total_records: int = 0
    successful_records: int = 0
    failed_records: int = 0
    rule_metrics: Dict[str, RuleMetrics] = field(default_factory=dict)
    column_validation_errors: List[str] = field(default_factory=list)
    
    @property
    def duration_seconds(self) -> float:
        end = self.end_time or time.time()
        return end - self.start_time
    
    @property
    def success_rate(self) -> float:
        if self.total_records == 0:
            return 0.0
        return self.successful_records / self.total_records
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for logging"""
        return {
            'duration_seconds': self.duration_seconds,
            'total_records': self.total_records,
            'successful_records': self.successful_records,
            'failed_records': self.failed_records,
            'success_rate': self.success_rate,
            'rule_count': len(self.rule_metrics),
            'column_validation_errors': len(self.column_validation_errors)
        }


class MetricsCollector:
    """Collects and manages processing metrics"""
    
    def __init__(self):
        self.metrics = ProcessingMetrics()
        self._rule_timers: Dict[str, float] = {}
    
    def start_rule(self, rule_name: str, group: str) -> None:
        """Start timing a rule"""
        key = f"{group}:{rule_name}"
        self._rule_timers[key] = time.time()
        
        if key not in self.metrics.rule_metrics:
            self.metrics.rule_metrics[key] = RuleMetrics(
                rule_name=rule_name,
                group=group
            )
    
    def end_rule(self, rule_name: str, group: str, records_processed: int = 0) -> None:
        """End timing a rule"""
        key = f"{group}:{rule_name}"
        if key in self._rule_timers:
            duration = (time.time() - self._rule_timers[key]) * 1000
            self.metrics.rule_metrics[key].execution_time_ms = duration
            self.metrics.rule_metrics[key].records_processed = records_processed
            del self._rule_timers[key]
    
    def record_rule_error(self, rule_name: str, group: str, error: str) -> None:
        """Record rule error"""
        key = f"{group}:{rule_name}"
        if key in self.metrics.rule_metrics:
            self.metrics.rule_metrics[key].error_count += 1
            self.metrics.rule_metrics[key].error_messages.append(error)
    
    def record_column_error(self, error: str) -> None:
        """Record column validation error"""
        self.metrics.column_validation_errors.append(error)
    
    def finalize(self, total_records: int, successful_records: int) -> None:
        """Finalize metrics"""
        self.metrics.end_time = time.time()
        self.metrics.total_records = total_records
        self.metrics.successful_records = successful_records
        self.metrics.failed_records = total_records - successful_records