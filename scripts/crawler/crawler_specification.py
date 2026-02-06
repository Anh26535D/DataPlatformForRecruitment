from dataclasses import dataclass, asdict
from typing import Optional, List
from datetime import datetime
import json

@dataclass
class JobItem:
    """
    Standardized specification for a Job Advertisement.
    All crawlers should map their data to this structure before sending to Kafka.
    """
    job_title: str
    company: str
    salary_min: Optional[float] = None
    salary_max: Optional[float] = None
    salary_raw: Optional[str] = None
    yrs_of_exp_min: Optional[float] = None
    job_city: Optional[str] = None
    skills: Optional[str] = None
    requirements: Optional[str] = None
    url: str = ""
    source: str = ""
    crawled_at: str = ""

    def to_json(self):
        return json.dumps(asdict(self), ensure_ascii=False)

    def to_dict(self):
        return asdict(self)

def validate_job_data(data: dict) -> bool:
    """
    Validates if the dictionary conforms to the JobItem specification.
    """
    required_fields = ['job_title', 'company', 'url', 'source']
    for field in required_fields:
        if field not in data or not data[field]:
            return False
    return True
