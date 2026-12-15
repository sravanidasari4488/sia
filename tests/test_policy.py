import pytest

from geointel.policy import build_policy_brief


def analysis(urban=30, forest=20, vegetation=40, water=2, bare=8, temperature=28, aqi=50):
    return {
        "locality": "Test Area",
        "landcover_percentages": {"urban": urban, "forest": forest, "vegetation": vegetation,
                                  "water": water, "bare": bare},
        "weather": {"temperature": temperature},
        "air_quality": {"us_aqi": {"value": aqi}},
    }


def test_no_findings_for_a_green_area():
    brief = build_policy_brief(analysis())
    assert brief["findings"] == []
    assert "does not mean" in brief["markdown"]


def test_high_priority_findings_come_first():
    brief = build_policy_brief(analysis(urban=80, forest=0, vegetation=5, bare=25, aqi=180))
    priorities = [f["priority"] for f in brief["findings"]]
    assert priorities == sorted(priorities, key=["High", "Medium"].index)
    assert len(priorities) == 3


def test_missing_data_is_reported_not_guessed():
    data = analysis()
    data["weather"] = None
    data["air_quality"] = {"us_aqi": None}
    assert build_policy_brief(data)["not_checked"] == ["temperature", "air quality"]


@pytest.mark.parametrize("bad", [None, {}, {"landcover_percentages": {"urban": "80"}}])
def test_land_cover_is_required(bad):
    with pytest.raises(ValueError):
        build_policy_brief(bad)
