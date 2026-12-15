from typing import Dict, Optional
from .models import LandCoverResult


class CarbonFootprintCalculator:
    """
    Calculate carbon footprint and sequestration potential based on land cover
    
    Uses IPCC standards and Indian context for calculations
    """
    
    # Carbon sequestration rates (tonnes CO2 per hectare per year)
    # Based on IPCC guidelines and Indian forest research
    SEQUESTRATION_RATES = {
        'forest': 5.5,  # Dense forest (tonnes CO2/ha/year)
        'vegetation': 2.2,  # Sparse vegetation/crops (tonnes CO2/ha/year)
        'urban': -0.5,  # Urban areas emit CO2 (negative sequestration)
        'water': 0.0  # Water bodies don't sequester carbon
    }
    
    # Carbon emission factors (tonnes CO2 per hectare per year)
    EMISSION_FACTORS = {
        'urban': 8.5,  # Urban areas emit CO2 (buildings, vehicles, industry)
        'forest': 0.0,
        'vegetation': 0.0,
        'water': 0.0
    }
    
    @classmethod
    def calculate_carbon_impact(cls, land_cover: LandCoverResult, area_km2: float) -> Dict:
        """
        Calculate carbon footprint and sequestration potential
        
        Args:
            land_cover: Land cover classification results
            area_km2: Total area in square kilometers
            
        Returns:
            Dictionary with carbon calculations in tonnes CO2/year and rupees
        """
        area_hectares = area_km2 * 100  # Convert km² to hectares
        
        # Calculate sequestration (positive = absorbs CO2)
        forest_sequestration = (land_cover.forest / 100) * area_hectares * cls.SEQUESTRATION_RATES['forest']
        vegetation_sequestration = (land_cover.vegetation / 100) * area_hectares * cls.SEQUESTRATION_RATES['vegetation']
        urban_sequestration = (land_cover.urban / 100) * area_hectares * cls.SEQUESTRATION_RATES['urban']
        
        total_sequestration = forest_sequestration + vegetation_sequestration + urban_sequestration
        
        # Calculate emissions (negative = emits CO2)
        urban_emissions = (land_cover.urban / 100) * area_hectares * cls.EMISSION_FACTORS['urban']
        
        # Net carbon impact (negative = net emitter, positive = net sequester)
        net_carbon_impact = total_sequestration - urban_emissions
        
        # Carbon credit value (Indian carbon credit market rate: ~₹500-800 per tonne CO2)
        # Using conservative estimate of ₹600 per tonne
        CARBON_CREDIT_RATE_RUPEES = 600
        
        sequestration_value_rupees = total_sequestration * CARBON_CREDIT_RATE_RUPEES
        emission_cost_rupees = urban_emissions * CARBON_CREDIT_RATE_RUPEES
        net_value_rupees = net_carbon_impact * CARBON_CREDIT_RATE_RUPEES
        
        return {
            'area_km2': round(area_km2, 2),
            'area_hectares': round(area_hectares, 2),
            'carbon_sequestration': {
                'forest_co2_per_year': round(forest_sequestration, 2),
                'vegetation_co2_per_year': round(vegetation_sequestration, 2),
                'urban_co2_per_year': round(urban_sequestration, 2),
                'total_sequestration_co2_per_year': round(total_sequestration, 2),
                'value_rupees_per_year': round(sequestration_value_rupees, 2)
            },
            'carbon_emissions': {
                'urban_co2_per_year': round(urban_emissions, 2),
                'cost_rupees_per_year': round(emission_cost_rupees, 2)
            },
            'net_carbon_impact': {
                'co2_per_year': round(net_carbon_impact, 2),
                'status': 'Net Carbon Sink' if net_carbon_impact > 0 else 'Net Carbon Emitter',
                'value_rupees_per_year': round(net_value_rupees, 2)
            },
            'carbon_credit_rate_rupees_per_tonne': CARBON_CREDIT_RATE_RUPEES,
            'methodology': 'Rough estimate: land cover shares multiplied by fixed, assumed rates. Not measured or validated.'
        }


class EconomicImpactAnalyzer:
    """
    Analyze economic impact based on land cover and environmental factors
    
    All values in Indian Rupees (₹)
    """
    
    # Property value multipliers (relative to base urban property value)
    # Based on Indian real estate market research
    PROPERTY_VALUE_MULTIPLIERS = {
        'urban': 1.0,  # Base value
        'forest': 0.1,  # Forest land has lower property value
        'vegetation': 0.3,  # Agricultural/vegetation land
        'water': 0.05  # Water bodies
    }
    
    # Green space premium (percentage increase in property value per 1% green space)
    GREEN_SPACE_PREMIUM = 0.5  # 0.5% increase per 1% green space
    
    # Tourism potential (annual revenue per km²)
    TOURISM_POTENTIAL = {
        'forest': 500000,  # ₹5 lakh per km² per year for forest areas
        'water': 800000,  # ₹8 lakh per km² per year for water bodies
        'vegetation': 200000,  # ₹2 lakh per km² per year for vegetation
        'urban': 100000  # ₹1 lakh per km² per year for urban tourism
    }
    
    # Agricultural productivity (annual revenue per km²)
    AGRICULTURAL_PRODUCTIVITY = 1500000  # ₹15 lakh per km² per year for agricultural land
    
    # Health cost savings (annual savings per person per 1% green space increase)
    HEALTH_COST_SAVINGS_PER_PERSON = 500  # ₹500 per person per year per 1% green space
    
    @classmethod
    def calculate_economic_impact(cls, land_cover: LandCoverResult, area_km2: float,
                                 population: Optional[int] = None,
                                 base_property_value_per_km2: float = 500000000) -> Dict:
        """
        Calculate economic impact in Indian Rupees
        
        Args:
            land_cover: Land cover classification results
            area_km2: Total area in square kilometers
            population: Optional population count
            base_property_value_per_km2: Base property value per km² (default ₹50 crore)
            
        Returns:
            Dictionary with economic impact calculations in rupees
        """
        # Property value analysis
        urban_area_km2 = (land_cover.urban / 100) * area_km2
        forest_area_km2 = (land_cover.forest / 100) * area_km2
        vegetation_area_km2 = (land_cover.vegetation / 100) * area_km2
        water_area_km2 = (land_cover.water / 100) * area_km2
        
        total_green_space_pct = land_cover.forest + land_cover.vegetation
        
        # Calculate property values
        urban_property_value = urban_area_km2 * base_property_value_per_km2 * cls.PROPERTY_VALUE_MULTIPLIERS['urban']
        forest_property_value = forest_area_km2 * base_property_value_per_km2 * cls.PROPERTY_VALUE_MULTIPLIERS['forest']
        vegetation_property_value = vegetation_area_km2 * base_property_value_per_km2 * cls.PROPERTY_VALUE_MULTIPLIERS['vegetation']
        water_property_value = water_area_km2 * base_property_value_per_km2 * cls.PROPERTY_VALUE_MULTIPLIERS['water']
        
        total_property_value = urban_property_value + forest_property_value + vegetation_property_value + water_property_value
        
        # Green space premium (applies to urban areas)
        green_space_premium_value = urban_property_value * (total_green_space_pct / 100) * (cls.GREEN_SPACE_PREMIUM / 100)
        
        # Tourism potential
        forest_tourism = forest_area_km2 * cls.TOURISM_POTENTIAL['forest']
        water_tourism = water_area_km2 * cls.TOURISM_POTENTIAL['water']
        vegetation_tourism = vegetation_area_km2 * cls.TOURISM_POTENTIAL['vegetation']
        urban_tourism = urban_area_km2 * cls.TOURISM_POTENTIAL['urban']
        
        total_tourism_potential = forest_tourism + water_tourism + vegetation_tourism + urban_tourism
        
        # Agricultural productivity
        agricultural_potential = vegetation_area_km2 * cls.AGRICULTURAL_PRODUCTIVITY
        
        # Health cost savings
        health_savings = 0
        if population:
            health_savings = population * total_green_space_pct * cls.HEALTH_COST_SAVINGS_PER_PERSON
        
        # Total economic value
        total_economic_value = (
            total_property_value +
            green_space_premium_value +
            total_tourism_potential +
            agricultural_potential +
            health_savings
        )
        
        return {
            'area_km2': round(area_km2, 2),
            'land_cover_breakdown': {
                'urban_km2': round(urban_area_km2, 2),
                'forest_km2': round(forest_area_km2, 2),
                'vegetation_km2': round(vegetation_area_km2, 2),
                'water_km2': round(water_area_km2, 2)
            },
            'property_values_rupees': {
                'urban_property_value': round(urban_property_value, 2),
                'forest_property_value': round(forest_property_value, 2),
                'vegetation_property_value': round(vegetation_property_value, 2),
                'water_property_value': round(water_property_value, 2),
                'total_property_value': round(total_property_value, 2),
                'green_space_premium': round(green_space_premium_value, 2)
            },
            'tourism_potential_rupees_per_year': {
                'forest_tourism': round(forest_tourism, 2),
                'water_tourism': round(water_tourism, 2),
                'vegetation_tourism': round(vegetation_tourism, 2),
                'urban_tourism': round(urban_tourism, 2),
                'total_tourism_potential': round(total_tourism_potential, 2)
            },
            'agricultural_potential_rupees_per_year': round(agricultural_potential, 2),
            'health_cost_savings_rupees_per_year': round(health_savings, 2) if population else None,
            'total_economic_value_rupees': round(total_economic_value, 2),
            'currency': 'INR (Indian Rupees)',
            'methodology': 'Illustrative estimate from hardcoded per-km2 values. Not market data or a valuation.'
        }
