from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any

class AgentSpec(BaseModel):
    universe: List[str]
    signals: List[Dict[str, Any]]
    decision_rule: Dict[str, Any]
    risk: Dict[str, Any]
    model_profiles: Dict[str, str]
    slo: Dict[str, Any]

class AgentCreate(BaseModel):
    owner_user_id: str
    name: str
    spec: AgentSpec

class Agent(BaseModel):
    id: str
    owner_user_id: str
    name: str
    spec: AgentSpec
    status: str = "active"
    version: int = 1

class RunResponse(BaseModel):
    run_id: str
    status: str

class QueryRequest(BaseModel):
    view: str
    params: Dict[str, Any] = Field(default_factory=dict)
