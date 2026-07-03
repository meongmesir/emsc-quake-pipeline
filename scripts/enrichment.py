"""
enrichment.py - Feature engineering for earthquake events.
"""
def enrich_event(event: dict) -> dict:
    """
    Add derived features to the event dictionary.
    """
    enriched = event.copy()
    
    depth = enriched.get('depth', 0) or 0
    mag = enriched.get('mag', 0) or 0
    
    # Depth category
    if depth < 70:
        enriched['depth_category'] = 'shallow'
    elif depth <= 300:
        enriched['depth_category'] = 'intermediate'
    else:
        enriched['depth_category'] = 'deep'
        
    # Magnitude category
    if mag < 3:
        enriched['mag_category'] = 'minor'
    elif mag < 4:
        enriched['mag_category'] = 'light'
    elif mag < 5:
        enriched['mag_category'] = 'moderate'
    elif mag < 6:
        enriched['mag_category'] = 'strong'
    elif mag < 7:
        enriched['mag_category'] = 'major'
    else:
        enriched['mag_category'] = 'great'
        
    # Mag-depth ratio
    denominator = float(depth) + 10.0
    if denominator == 0:
        denominator = 0.1
    enriched['mag_depth_ratio'] = float(mag) / denominator
    
    return enriched
