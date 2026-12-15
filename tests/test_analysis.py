"""Offline tests: no API keys or network needed."""
import pytest

from geointel.impact import CarbonFootprintCalculator
from geointel.landcover import LandCoverClassifier, SpectralIndexClassifier
from geointel.models import LandCoverResult, WeatherData
from geointel.risk import ClimateRiskCalculator


def aggregate(counts):
    result, meta = LandCoverClassifier().aggregate_classes(counts)
    return result, meta


def weather(temperature=25, precipitation=0):
    return WeatherData(temperature, 50, precipitation, 1, 1000, (0, 0))


@pytest.mark.parametrize("counts", [{7: 40, 6: 60}, {7: 40, 6: 50, 4: 10}])
def test_bare_ground_is_never_merged_into_another_class(counts):
    result, _ = aggregate(counts)
    assert result.bare == pytest.approx(40)
    assert result.urban == pytest.approx(counts[6])


def test_dense_urban_values_are_not_adjusted():
    result, _ = aggregate({6: 99, 2: 1})
    assert result.urban == pytest.approx(99)
    assert result.vegetation == pytest.approx(1)


@pytest.mark.parametrize("trees, is_forest", [(277, False), (278, True)])
def test_forest_needs_more_than_quarter_square_km(trees, is_forest):
    result, _ = aggregate({1: trees, 6: 1000})
    assert (result.forest > 0) is is_forest
    assert (result.vegetation > 0) is not is_forest


def test_snow_and_masked_pixels_are_excluded_from_total():
    result, _ = aggregate({6: 50, 0: 50, 8: 100, -1: 100})
    assert result.total_pixels == 100


def test_empty_input_is_rejected():
    with pytest.raises(ValueError):
        aggregate({})


def test_spectral_areas_become_percentages():
    result = SpectralIndexClassifier().aggregate_areas_to_percentages(
        {0: 100, 1: 200, 2: 300, 3: 400}, 1000)
    assert (result.water, result.forest, result.urban, result.vegetation) == pytest.approx((10, 20, 30, 40))


@pytest.mark.parametrize("water, rain, expected", [(9, 11, "High"), (9, 0, "Medium"), (5, 50, "Low")])
def test_flood_rule_thresholds(water, rain, expected):
    cover = LandCoverResult(urban=0, forest=0, vegetation=0, water=water, total_pixels=1)
    assert ClimateRiskCalculator.calculate_flood_risk(weather(precipitation=rain), cover) == expected


def test_carbon_figures_are_labelled_as_estimates():
    cover = LandCoverResult(urban=100, forest=0, vegetation=0, water=0, total_pixels=1)
    report = CarbonFootprintCalculator.calculate_carbon_impact(cover, 1.0)
    assert report["net_carbon_impact"]["status"] == "Net Carbon Emitter"
    assert "estimate" in report["methodology"]
