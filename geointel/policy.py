"""Policy Action Briefs from an analysis result.

Rule-based. The thresholds are proposed starting points, not official standards,
and the suggested agencies have not endorsed or reviewed them.
"""

LIMITATIONS = [
    "Thresholds are proposed starting points and are not official standards.",
    "Weather and air quality are readings from one moment, not long-term trends.",
    "Land cover comes from Google Dynamic World and needs ground checks before any decision.",
    "Draft for discussion. No agency has reviewed or endorsed it.",
]

PRIORITY_ORDER = {"High": 0, "Medium": 1}


def _number(value):
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _finding(issue, priority, evidence, actions, central, local):
    return {
        "issue": issue,
        "priority": priority,
        "evidence": evidence,
        "actions": actions,
        "central_agency": central,
        "local_body": local,
    }


def build_policy_brief(analysis):
    """Turn a locality or polygon analysis result into a Policy Action Brief."""
    cover = (analysis or {}).get("landcover_percentages") or {}
    urban, forest, vegetation, water = (
        _number(cover.get(k)) for k in ("urban", "forest", "vegetation", "water"))
    if None in (urban, forest, vegetation, water):
        raise ValueError("landcover_percentages with urban, forest, vegetation and water is required")

    bare = _number(cover.get("bare"))
    temperature = _number((analysis.get("weather") or {}).get("temperature"))
    aqi = _number(((analysis.get("air_quality") or {}).get("us_aqi") or {}).get("value"))
    green = forest + vegetation
    findings = []

    if urban >= 60 and green < 15:
        findings.append(_finding(
            "Low green cover in a built-up area", "High" if green < 8 else "Medium",
            f"Urban {urban:.1f}% (trigger: 60% or more); green cover {green:.1f}% (trigger: under 15%)",
            ["Map vacant plots and road edges suitable for planting",
             "Add a green cover requirement to new building approvals"],
            "Ministry of Housing and Urban Affairs", "Municipal corporation"))

    if urban >= 60 and temperature is not None and temperature >= 35:
        findings.append(_finding(
            "Heat exposure in a built-up area", "High" if temperature >= 40 else "Medium",
            f"Temperature {temperature:.1f} C (trigger: 35 C or more); urban {urban:.1f}%",
            ["Check the local heat action plan covers this area",
             "Open shaded rest points with drinking water"],
            "National Disaster Management Authority", "State Disaster Management Authority"))

    if water >= 5 and urban >= 50:
        findings.append(_finding(
            "Water bodies next to dense development", "Medium",
            f"Water {water:.1f}% (trigger: 5% or more); urban {urban:.1f}% (trigger: 50% or more)",
            ["Survey drains and water body boundaries for encroachment",
             "Review drainage capacity before the monsoon"],
            "National Disaster Management Authority", "Municipal corporation"))

    if bare is not None and bare >= 20:
        findings.append(_finding(
            "Large share of bare ground", "Medium",
            f"Bare ground {bare:.1f}% (trigger: 20% or more)",
            ["Field-check whether the land is construction, fallow or eroding",
             "Require dust control or ground cover where needed"],
            "Ministry of Environment, Forest and Climate Change", "State Pollution Control Board"))

    if aqi is not None and aqi > 100:
        findings.append(_finding(
            "Poor air quality", "High" if aqi > 150 else "Medium",
            f"US AQI {aqi:.0f} (trigger: above 100)",
            ["Confirm with the nearest ground monitoring station",
             "Inspect local dust, traffic and burning sources"],
            "Central Pollution Control Board", "State Pollution Control Board"))

    findings.sort(key=lambda f: PRIORITY_ORDER[f["priority"]])

    area = ", ".join(str(analysis[k]) for k in ("locality", "city") if analysis.get(k))
    area = area or analysis.get("area_name") or "Selected area"
    not_checked = [name for name, value in
                   (("bare ground", bare), ("temperature", temperature), ("air quality", aqi))
                   if value is None]
    brief = {
        "title": f"Policy Action Brief: {area}",
        "satellite_date": analysis.get("satellite_date"),
        "findings": findings,
        "not_checked": not_checked,
        "limitations": LIMITATIONS,
    }
    brief["markdown"] = to_markdown(brief)
    return brief


def to_markdown(brief):
    lines = [f"# {brief['title']}", "",
             f"Satellite image date: {brief['satellite_date'] or 'not available'}", ""]
    if not brief["findings"]:
        lines += ["No rule was triggered by the data checked. This does not mean the area has no risks.", ""]
    for f in brief["findings"]:
        lines += [f"## {f['issue']} ({f['priority']} priority)", "",
                  f"Evidence: {f['evidence']}", "",
                  f"Central agency: {f['central_agency']}  ",
                  f"Local body: {f['local_body']}", "",
                  "Proposed actions:"]
        lines += [f"- {a}" for a in f["actions"]] + [""]
    if brief["not_checked"]:
        lines += [f"Not checked (no data): {', '.join(brief['not_checked'])}", ""]
    lines += ["## Limitations"] + [f"- {x}" for x in brief["limitations"]]
    return "\n".join(lines) + "\n"
