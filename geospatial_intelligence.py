"""Command-line entry point: python geospatial_intelligence.py "Paris, France" """
import json
import os
import warnings

from dotenv import load_dotenv

from geointel import GeospatialIntelligenceSystem

warnings.filterwarnings('ignore')
load_dotenv()


def main():
    """Example usage"""
    import sys
    
    # Get API keys from environment variables
    opencage_key = os.getenv('OPENCAGE_API_KEY')
    openweather_key = os.getenv('OPENWEATHER_API_KEY')
    
    if not opencage_key:
        raise ValueError("OPENCAGE_API_KEY environment variable not set")
    if not openweather_key:
        raise ValueError("OPENWEATHER_API_KEY environment variable not set")
    
    # Initialize system
    system = GeospatialIntelligenceSystem(opencage_key, openweather_key)
    
    # Get location from command line or use default
    location = sys.argv[1] if len(sys.argv) > 1 else "Paris, France"
    
    # Run analysis
    print(f"Analyzing location: {location}")
    result = system.analyze_location(location)
    
    # Output JSON
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
