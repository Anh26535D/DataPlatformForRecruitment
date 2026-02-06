from datetime import timedelta
import re

def parse_time_string(time_str):
    """
    Parses a human-readable time string (e.g., "15m", "1h", "2h30m") into a cron expression or timedelta.
    
    Supported units:
    - s, sec, secs: Seconds
    - m, min, mins: Minutes
    - h, hour, hours: Hours
    - d, day, days: Days
    
    Returns:
    - str: Cron expression if it fits simple minute intervals (e.g., "*/15 * * * *") and has no seconds component.
    - timedelta: For everything else.
    """
    time_str = time_str.lower().replace(" ", "")
    total_seconds = 0
    
    # Regex to find all (value, unit) pairs
    matches = re.findall(r"(\d+)([a-z]+)", time_str)
    
    if not matches:
        raise ValueError(f"Invalid time string format: {time_str}")

    for value, unit in matches:
        value = int(value)
        if unit in ['s', 'sec', 'secs', 'second', 'seconds']:
            total_seconds += value
        elif unit in ['m', 'min', 'mins']:
            total_seconds += value * 60
        elif unit in ['h', 'hour', 'hours']:
            total_seconds += value * 3600
        elif unit in ['d', 'day', 'days']:
            total_seconds += value * 86400
        else:
            raise ValueError(f"Unknown unit: {unit}")

    # Convert to simple cron if possible (must be minute-aligned)
    if total_seconds % 60 == 0:
        minutes = total_seconds // 60
        
        if minutes == 60:
            return "@hourly"
        if minutes == 1440:
            return "@daily"
            
        # If it's less than an hour and divides 60 evenly (e.g. 15m, 20m, 30m)
        if minutes < 60 and minutes > 0 and 60 % minutes == 0:
            return f"*/{minutes} * * * *"
            
    # For other cases (seconds, irregular minutes), return timedelta
    return timedelta(seconds=total_seconds)
