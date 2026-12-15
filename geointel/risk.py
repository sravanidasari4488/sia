from typing import Dict, Tuple, List, Optional
from .models import AirQualityData, LandCoverResult, WeatherData


class ClimateRiskCalculator:
    """Calculate climate risks based on weather and land cover data"""
    
    @staticmethod
    def calculate_flood_risk(weather: WeatherData, land_cover: LandCoverResult, 
                           forecast: List[Dict] = None) -> str:
        """
        Calculate flood risk based on new rules:
        - if water% > 8 AND rainfall > 10mm → High
        - if water% > 5 → Medium
        - else Low
        """
        water_percent = land_cover.water
        rainfall = weather.precipitation
        
        if water_percent > 8 and rainfall > 10:
            return "High"
        elif water_percent > 5:
            return "Medium"
        else:
            return "Low"
    
    @staticmethod
    def calculate_heat_risk(weather: WeatherData, land_cover: LandCoverResult) -> str:
        """
        Calculate heat risk based on new rules:
        - if urban% > 50 AND temperature > 35°C → High
        - if urban% > 40 → Medium
        - else Low
        """
        urban_percent = land_cover.urban
        temperature = weather.temperature
        
        if urban_percent > 50 and temperature > 35:
            return "High"
        elif urban_percent > 40:
            return "Medium"
        else:
            return "Low"
    
    @staticmethod
    def calculate_drought_risk(weather: WeatherData, land_cover: LandCoverResult,
                              forecast: List[Dict] = None) -> str:
        """
        Calculate drought risk based on new rules:
        - if vegetation% < 20 AND rainfall < 5mm → High
        - if vegetation% < 30 → Medium
        - else Low
        """
        vegetation_percent = land_cover.vegetation
        rainfall = weather.precipitation
        
        if vegetation_percent < 20 and rainfall < 5:
            return "High"
        elif vegetation_percent < 30:
            return "Medium"
        else:
            return "Low"


class UrbanisationRiskCalculator:
    """
    Calculate Urbanisation Risk Score (URS) based on normalized inputs
    
    Formula: URS = (w₁ × U) + (w₂ × (1 − V)) + (w₃ × P) + (w₄ × I)
    
    Where:
    - U = Urban/Built-up land fraction (0-1)
    - V = Vegetation/Green cover fraction (0-1)
    - P = Population density (normalized 0-1)
    - I = Infrastructure stress (0-1)
    
    Weights:
    - w₁ = 0.40 (Urban dominance)
    - w₂ = 0.30 (Loss of vegetation)
    - w₃ = 0.20 (Population pressure)
    - w₄ = 0.10 (Infrastructure stress)
    """
    
    # Weights for the URS formula
    WEIGHT_URBAN = 0.40
    WEIGHT_VEGETATION_LOSS = 0.30
    WEIGHT_POPULATION = 0.20
    WEIGHT_INFRASTRUCTURE = 0.10
    
    @staticmethod
    def normalize_population_density(population_per_km2: float) -> float:
        """
        Normalize population density to 0-1 range
        
        Uses typical ranges:
        - Rural: 0-1000 per km² → 0.0-0.2
        - Suburban: 1000-5000 per km² → 0.2-0.5
        - Urban: 5000-15000 per km² → 0.5-0.8
        - Dense urban: >15000 per km² → 0.8-1.0
        """
        if population_per_km2 <= 0:
            return 0.0
        elif population_per_km2 <= 1000:
            return min(0.2, population_per_km2 / 5000)
        elif population_per_km2 <= 5000:
            return 0.2 + ((population_per_km2 - 1000) / 4000) * 0.3
        elif population_per_km2 <= 15000:
            return 0.5 + ((population_per_km2 - 5000) / 10000) * 0.3
        else:
            return min(1.0, 0.8 + ((population_per_km2 - 15000) / 20000) * 0.2)
    
    @staticmethod
    def estimate_infrastructure_stress(urban_fraction: float, population_normalized: float,
                                      air_quality: Optional[AirQualityData] = None) -> float:
        """
        Estimate infrastructure stress based on urban density, population, and air quality
        
        Args:
            urban_fraction: Urban land fraction (0-1)
            population_normalized: Normalized population density (0-1)
            air_quality: Optional air quality data
            
        Returns:
            Infrastructure stress score (0-1)
        """
        # Base stress from urban density
        base_stress = urban_fraction * 0.5
        
        # Add population pressure
        population_stress = population_normalized * 0.3
        
        # Add air quality stress (if available)
        air_quality_stress = 0.0
        if air_quality:
            # Higher AQI = higher stress
            # AQI 1-2 (Good/Fair) → 0.0-0.1
            # AQI 3 (Moderate) → 0.2
            # AQI 4 (Poor) → 0.4
            # AQI 5 (Very Poor) → 0.6
            aqi_stress_map = {1: 0.0, 2: 0.1, 3: 0.2, 4: 0.4, 5: 0.6}
            air_quality_stress = aqi_stress_map.get(air_quality.aqi, 0.0)
        
        total_stress = base_stress + population_stress + air_quality_stress
        return min(1.0, total_stress)
    
    @staticmethod
    def apply_vegetation_floor_rule(urban_fraction: float, vegetation_fraction: float) -> Tuple[float, float]:
        """
        Apply vegetation floor rule to prevent unrealistic risk inflation
        
        If U > 0.95 and V < 0.05:
            V = 0.05
            U = U - 0.05
        
        Args:
            urban_fraction: Urban land fraction (0-1)
            vegetation_fraction: Vegetation fraction (0-1)
            
        Returns:
            Tuple of (adjusted_urban_fraction, adjusted_vegetation_fraction)
        """
        if urban_fraction > 0.95 and vegetation_fraction < 0.05:
            adjusted_vegetation = 0.05
            adjusted_urban = max(0.0, urban_fraction - 0.05)
            return adjusted_urban, adjusted_vegetation
        return urban_fraction, vegetation_fraction
    
    @classmethod
    def calculate_urbanisation_risk(cls, land_cover: LandCoverResult,
                                    population_per_km2: Optional[float] = None,
                                    air_quality: Optional[AirQualityData] = None) -> Dict:
        """
        Calculate Urbanisation Risk Score (URS) for a region
        
        Args:
            land_cover: Land cover classification results
            population_per_km2: Optional population density per km²
            air_quality: Optional air quality data
            
        Returns:
            Dictionary with URS score, risk level, and breakdown
        """
        # Convert percentages to fractions (0-1)
        U = land_cover.urban / 100.0
        V = (land_cover.vegetation + land_cover.forest) / 100.0
        
        # Apply vegetation floor rule
        U, V = cls.apply_vegetation_floor_rule(U, V)
        
        # Normalize population density (default to moderate if not provided)
        if population_per_km2 is None:
            # Estimate based on urban fraction
            # High urban → assume high population
            estimated_pop = U * 15000  # Scale to typical urban density
            P = cls.normalize_population_density(estimated_pop)
        else:
            P = cls.normalize_population_density(population_per_km2)
        
        # Calculate infrastructure stress
        I = cls.estimate_infrastructure_stress(U, P, air_quality)
        
        # Calculate URS using the formula
        # URS = (w₁ × U) + (w₂ × (1 − V)) + (w₃ × P) + (w₄ × I)
        urs = (
            cls.WEIGHT_URBAN * U +
            cls.WEIGHT_VEGETATION_LOSS * (1 - V) +
            cls.WEIGHT_POPULATION * P +
            cls.WEIGHT_INFRASTRUCTURE * I
        )
        
        # Clamp to 0-1 range
        urs = max(0.0, min(1.0, urs))
        
        # Determine risk level
        if urs < 0.3:
            risk_level = "Low"
        elif urs < 0.6:
            risk_level = "Moderate"
        elif urs < 0.8:
            risk_level = "High"
        else:
            risk_level = "Critical"
        
        return {
            'urs_score': round(urs, 4),
            'risk_level': risk_level,
            'breakdown': {
                'urban_contribution': round(cls.WEIGHT_URBAN * U, 4),
                'vegetation_loss_contribution': round(cls.WEIGHT_VEGETATION_LOSS * (1 - V), 4),
                'population_contribution': round(cls.WEIGHT_POPULATION * P, 4),
                'infrastructure_contribution': round(cls.WEIGHT_INFRASTRUCTURE * I, 4)
            },
            'inputs': {
                'urban_fraction': round(U, 4),
                'vegetation_fraction': round(V, 4),
                'population_normalized': round(P, 4),
                'infrastructure_stress': round(I, 4)
            },
            'formula': 'URS = (0.40 × U) + (0.30 × (1 − V)) + (0.20 × P) + (0.10 × I)'
        }

    @classmethod
    def calculate_esi(cls, land_cover: LandCoverResult,
                     air_quality: Optional[AirQualityData] = None) -> Dict:
        """Calculate Environmental Sustainability Index (ESI)"""
        V = (land_cover.forest + land_cover.vegetation) / 100.0

        aqi_score = 1.0
        if air_quality:
            aqi_score = max(0.0, 1.0 - (air_quality.aqi - 1) / 4.0)

        esi = (0.6 * V) + (0.4 * aqi_score)

        return {
            'esi_score': round(esi, 4),
            'rating': 'Excellent' if esi > 0.8 else 'Good' if esi > 0.6 else 'Fair' if esi > 0.4 else 'Poor'
        }
