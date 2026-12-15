# Satellite-based Geospatial Intelligence System

A Flask API and React app that estimates land cover for a city, locality or hand-drawn area from satellite data, and shows live weather, air quality and hazard feeds.

## What it does

- Land cover from Google Dynamic World: urban, forest, vegetation, water, bare ground
- A second, rule-based Sentinel-2 classifier using NDVI and MNDWI
- Year-by-year comparison of land cover
- Weather and air quality (OpenWeather), earthquakes (USGS), storms (NOAA)
- Optional Gemini summaries and Supabase caching
- Policy Action Briefs: rule-based proposed actions with a lead agency and local body, downloadable as Markdown

## Limitations

- The Sentinel-2 classifier counts bare soil as urban. Its thresholds have not been validated against ground truth.
- Flood, heat, drought and urbanisation risk are hand-written rules, not trained or validated models.
- Policy brief thresholds are proposed starting points; no agency has reviewed them.
- Carbon and economic figures are illustrative estimates from fixed, assumed rates.

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env              # add your own keys
python authenticate_earth_engine.py
python api_server.py              # http://localhost:5000
```

In a second terminal:

```bash
cd frontend
cp .env.example .env
npm install
npm start                         # http://localhost:3000
```

Command line: `python geospatial_intelligence.py "Paris, France"`

## Tests

The tests run offline and need no keys.

```bash
pip install -r requirements-dev.txt
python -m pytest
```

## Layout

- `api_server.py`: HTTP routes
- `geointel/`: geocoding, Earth Engine, classification, risk and data feeds
- `frontend/`: React app
- `tests/`: unit and smoke tests
