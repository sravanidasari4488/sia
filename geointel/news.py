import requests
from typing import Dict, List


class NewsService:
    """Handle weather-related news from NewsAPI"""
    
    def __init__(self, api_key: str = None):
        self.api_key = api_key
        self.base_url = "https://newsapi.org/v2"
    
    def get_weather_news(self) -> List[Dict]:
        """
        Fetch global daily weather and climate-related news from NewsAPI
        
        Uses /v2/everything endpoint for global news coverage.
        
        Returns:
            List of news headline dictionaries (max 5)
        """
        if not self.api_key:
            # Return empty list if no API key (non-blocking)
            return []
        
        try:
            # Global weather and climate keywords
            keywords = "weather OR climate OR temperature OR rainfall OR snowfall OR heatwave"
            
            # Use /v2/everything endpoint for global news
            url = f"{self.base_url}/everything"
            params = {
                'q': keywords,
                'language': 'en',
                'sortBy': 'publishedAt',
                'pageSize': 5,
                'apiKey': self.api_key
            }
            
            response = requests.get(url, params=params, timeout=10)
            
            if response.status_code != 200:
                # Handle rate limiting or errors gracefully
                if response.status_code == 429:
                    print("NewsAPI rate limit exceeded")
                else:
                    print(f"NewsAPI error: {response.status_code}")
                return []
            
            data = response.json()
            articles = data.get('articles', [])
            
            # Format news headlines
            news_headlines = []
            for article in articles[:5]:  # Limit to top 5
                if article.get('title') and article.get('title') != '[Removed]':
                    # Format published time
                    published_at = article.get('publishedAt', '')
                    published_time = None
                    if published_at:
                        try:
                            from datetime import datetime
                            dt = datetime.fromisoformat(published_at.replace('Z', '+00:00'))
                            published_time = dt.strftime('%Y-%m-%d %H:%M')
                        except:
                            published_time = published_at[:10]  # Fallback to date only
                    
                    news_headlines.append({
                        'title': article.get('title', ''),
                        'source': article.get('source', {}).get('name', 'Unknown'),
                        'published_at': published_time,
                        'url': article.get('url', '')
                    })
            
            return news_headlines
            
        except Exception as e:
            # Return empty list on error (non-blocking)
            print(f"Error fetching weather news: {str(e)}")
            return []
