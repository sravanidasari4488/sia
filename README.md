# Satellite-based Geospatial Intelligence System
 
A Flask and React application that turns satellite, weather and air quality data into land cover statistics, risk indicators and policy action briefs for a city, locality or hand-drawn area.
 
## Why
 
Earth observation data is widely available but hard to act on. This project takes a place name or a shape on a map and returns what covers the land, what the current conditions are, and which issues may need attention.
 
## Features
 
- **Area selection:** a whole city, a locality within it, or a custom polygon
- **Land cover:** urban, forest, vegetation, water and bare ground, from Google Dynamic World
- **Sentinel-2 analysis:** a rule-based classifier using NDVI and MNDWI
- **Change over time:** year-by-year land cover comparison
- **Live conditions:** weather and air quality, with earthquake and storm feeds
- **Risk indicators:** flood, heat, drought and urbanisation
- **Impact estimates:** carbon and economic figures
- **EO-UCAP Policy Action Briefs:** proposed actions with evidence, priority and suggested agencies
- **AI summaries and crop suggestions:** optional, using Gemini
 
## How it works
 
1. The place name is geocoded with OpenCage, and boundaries come from OpenStreetMap.
2. Google Earth Engine supplies satellite data for that boundary.
3. Pixels are grouped into land cover classes and converted to percentages.
4. Weather and air quality are fetched from OpenWeather.
5. Rules combine these into risk indicators and policy briefs.
 
## EO-UCAP Policy Action Briefs
 
After a locality or custom area analysis, **Generate brief** checks these conditions:
 
| Issue | Trigger | Central agency | Local body |
|---|---|---|---|
| Low green cover | Urban 60% or more, green cover under 15% | Ministry of Housing and Urban Affairs | Municipal corporation |
| Heat exposure | Urban 60% or more, 35 °C or more | National Disaster Management Authority | State Disaster Management Authority |
| Water near dense development | Water 5% or more, urban 50% or more | National Disaster Management Authority | Municipal corporation |
| Bare ground | Bare ground 20% or more | Ministry of Environment, Forest and Climate Change | State Pollution Control Board |
| Poor air quality | US AQI above 100 | Central Pollution Control Board | State Pollution Control Board |
 
Each brief lists the evidence behind every finding, names any data it could not check, and can be downloaded as Markdown. The rules are in `geointel/policy.py`.
 
## Tech stack
 
| Layer | Tools |
|---|---|
| Backend | Python, Flask |
| Frontend | React |
| Satellite data | Google Earth Engine (Dynamic World, Sentinel-2) |
| External data | OpenStreetMap, OpenCage, OpenWeather, USGS, NOAA, NewsAPI |
| Optional services | Gemini, Supabase (caching) |
| Tests | pytest |
 
## Setup
 
You need Python, Node.js, a Google Earth Engine account, and API keys for OpenCage and OpenWeather.
 
```bash
pip install -r requirements.txt
cp .env.example .env              # add your keys
python authenticate_earth_engine.py
python api_server.py              # http://localhost:5000
```
 
In a second terminal:
 
```bash
cd frontend
cp .env.example .env              # add your Google Maps key
npm install
npm start                         # http://localhost:3000
```
 
Command line:
 
```bash
python geospatial_intelligence.py "Vijayawada, India"
```
 
## API
 
All endpoints accept POST with JSON, except `/health` (GET).
 
| Endpoint | Purpose |
|---|---|
| `/analyze-city` | Analyse a whole city |
| `/localities` | List the localities in a city |
| `/analyze` | Analyse one locality |
| `/analyze-polygon` | Analyse a drawn area |
| `/analyze-sentinel2` | Sentinel-2 classification |
| `/detect-features` | Detect physical features |
| `/time-series` | Land cover change over time |
| `/urbanisation-risk` | Urbanisation risk score |
| `/carbon-footprint` | Carbon estimate |
| `/economic-impact` | Economic estimate |
| `/crop-recommendations` | Crop suggestions |
| `/ai-insights` | AI summary |
| `/policy-brief` | Policy Action Brief from an analysis result |
| `/health` | Health check |
 
## Project structure
 
```
api_server.py              HTTP routes
geospatial_intelligence.py Command-line entry point
geointel/                  Geocoding, Earth Engine, classification, risk, policy, data feeds
frontend/                  React app
tests/                     Unit and smoke tests
```
 
## Tests
 
The tests run offline and need no keys.
 
```bash
pip install -r requirements-dev.txt
python -m pytest
```
 
## Limitations
 
- The Sentinel-2 classifier counts bare soil as urban and has not been validated against ground truth.
- Policy brief thresholds and actions are proposals, not official standards, and no agency has reviewed them.
- Carbon and economic figures are illustrative estimates from fixed, assumed rates.
 
