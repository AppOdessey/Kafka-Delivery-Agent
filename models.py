from pydantic import BaseModel
from datetime import datetime
from typing import Optional


class LocationUpdate(BaseModel):
    """Sent by delivery partner (producer side)."""
    order_id: str
    partner_id: str
    lat: float
    lng: float
    speed_kmh: Optional[float] = None
    bearing: Optional[float] = None          # degrees (0 = north)
    timestamp: datetime = None

    def model_post_init(self, __context):
        if self.timestamp is None:
            self.timestamp = datetime.utcnow()


class LocationBroadcast(LocationUpdate):
    """Enriched payload pushed to WebSocket subscribers."""
    eta_minutes: Optional[int] = None        # computed or from routing API
    status: str = "on_the_way"              # on_the_way | arrived | delivered
