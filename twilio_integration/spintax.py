# backend/twilio/spintax.py

import re
import random

def resolve_spintax(text: str) -> str:
    """
    Parses a string with spintax formatted as {option1|option2|option3}.
    Example: "{Hi|Hey} {{ first_name }}, {reaching out|checking in}."
    """
    pattern = re.compile(r'\{([^{}]*)\}')
    
    while match := pattern.search(text):
        options = match.group(1).split('|')
        choice = random.choice(options)
        # Replace the matched spintax block with the random choice
        text = text[:match.start()] + choice + text[match.end():]
        
    return text