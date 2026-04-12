"""
Schema Validator for Supply Chain Pipeline.

Uses Pydantic for data validation with detailed error reporting.
Validates incoming data from OpenSky and Open-Meteo APIs before it hits GCS Bronze.

This ensures data quality by:
- Rejecting malformed records before they pollute the pipeline
- Logging validation failures for debugging
- Dead-letter invalid records instead of dropping silently
"""

from pydantic import BaseModel, Field, field_validator, ValidationError
from typing import Optional, List, Any, Dict
from datetime import datetime
from enum import Enum


class FlightStatus(str, Enum):
    """Valid flight statuses."""

    SCHEDULED = "scheduled"
    ACTIVE = "active"
    LANDED = "landed"
    CANCELLED = "cancelled"
    INCIDENT = "incident"
    DIVERTED = "diverted"


class WeatherSeverity(str, Enum):
    """Valid weather severity levels."""

    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class WeatherType(str, Enum):
    """Valid weather types."""

    CLEAR = "clear"
    RAIN = "rain"
    SNOW = "snow"
    FOG = "fog"
    STORM = "storm"


class OpenSkyFlight(BaseModel):
    """
    Schema for OpenSky flight data.

    Validates each flight record before it's published to Pub/Sub.
    """

    icao24: str = Field(
        description="24-bit ICAO aircraft address", min_length=6, max_length=6
    )
    callsign: Optional[str] = Field(default=None, max_length=10)
    origin_country: Optional[str] = Field(default=None, max_length=100)
    time_position: Optional[int] = Field(default=None, ge=0)
    last_contact: Optional[int] = Field(default=None, ge=0)
    longitude: Optional[float] = Field(default=None, ge=-180, le=180)
    latitude: Optional[float] = Field(default=None, ge=-90, le=90)
    geo_altitude: Optional[float] = Field(default=None, ge=0)
    on_ground: Optional[bool] = None
    velocity: Optional[float] = Field(default=None, ge=0)
    heading: Optional[float] = Field(default=None, ge=0, le=360)
    vertical_speed: Optional[float] = None
    departure_airport: Optional[str] = Field(default=None, max_length=4)
    arrival_airport: Optional[str] = Field(default=None, max_length=4)
    flight_status: FlightStatus = Field(default=FlightStatus.ACTIVE)
    delay_minutes: Optional[int] = Field(default=0, ge=0, le=1440)
    ingestion_timestamp: str

    @field_validator("icao24")
    @classmethod
    def icao24_uppercase(cls, v: str) -> str:
        """Ensure ICAO is uppercase."""
        return v.upper()

    @field_validator("departure_airport", "arrival_airport")
    @classmethod
    def airport_code_uppercase(cls, v: Optional[str]) -> Optional[str]:
        """Ensure airport codes are uppercase."""
        return v.upper() if v else v

    model_config = {
        "json_schema_extra": {
            "example": {
                "icao24": "abc123",
                "callsign": "AA1234",
                "origin_country": "United States",
                "latitude": 40.7128,
                "longitude": -74.0060,
                "departure_airport": "KJFK",
                "arrival_airport": "KLAX",
            }
        }
    }


class OpenMeteoWeather(BaseModel):
    """
    Schema for Open-Meteo weather data.
    """

    city: str = Field(description="City name", max_length=100)
    country: Optional[str] = Field(default=None, max_length=100)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    time: datetime
    temperature_2m_max: Optional[float] = None
    temperature_2m_min: Optional[float] = None
    precipitation_sum: float = Field(ge=0, default=0)
    rain_sum: float = Field(ge=0, default=0)
    snowfall_sum: float = Field(ge=0, default=0)
    wind_speed_10m_max: float = Field(ge=0, default=0)
    wind_direction_10m_dominant: Optional[float] = Field(default=None, ge=0, le=360)
    weather_code: int = Field(default=0, ge=0)
    ingestion_timestamp: str

    model_config = {
        "json_schema_extra": {
            "example": {
                "city": "New York",
                "country": "USA",
                "latitude": 40.7128,
                "longitude": -74.0060,
                "temperature_2m_max": 25.5,
                "precipitation_sum": 0.0,
            }
        }
    }


class SchemaValidationResult:
    """
    Result of schema validation with detailed errors.
    """

    def __init__(
        self,
        is_valid: bool,
        records: List[Any] = None,
        errors: List[Dict[str, Any]] = None,
    ):
        self.is_valid = is_valid
        self.records = records or []
        self.errors = errors or []
        self.valid_count = len(self.records)
        self.error_count = len(self.errors)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "is_valid": self.is_valid,
            "valid_count": self.valid_count,
            "error_count": self.error_count,
            "errors": self.errors[:10],  # Limit error details
        }

    def __bool__(self) -> bool:
        return self.is_valid


def validate_flight_records(raw_records: List[Dict]) -> SchemaValidationResult:
    """
    Validate a batch of flight records.

    Args:
        raw_records: List of raw flight dictionaries

    Returns:
        SchemaValidationResult with valid records and any errors
    """
    valid_records = []
    errors = []

    for idx, record in enumerate(raw_records):
        try:
            validated = OpenSkyFlight(**record)
            valid_records.append(validated.model_dump())
        except ValidationError as e:
            errors.append(
                {
                    "index": idx,
                    "record_id": record.get("icao24", "unknown"),
                    "error": e.errors(),
                    "timestamp": datetime.now().isoformat(),
                }
            )

    return SchemaValidationResult(
        is_valid=len(valid_records) > 0, records=valid_records, errors=errors
    )


def validate_weather_records(raw_records: List[Dict]) -> SchemaValidationResult:
    """
    Validate a batch of weather records.

    Args:
        raw_records: List of raw weather dictionaries

    Returns:
        SchemaValidationResult with valid records and any errors
    """
    valid_records = []
    errors = []

    for idx, record in enumerate(raw_records):
        try:
            validated = OpenMeteoWeather(**record)
            valid_records.append(validated.model_dump())
        except ValidationError as e:
            errors.append(
                {
                    "index": idx,
                    "city": record.get("city", "unknown"),
                    "error": e.errors(),
                    "timestamp": datetime.now().isoformat(),
                }
            )

    return SchemaValidationResult(
        is_valid=len(valid_records) > 0, records=valid_records, errors=errors
    )
