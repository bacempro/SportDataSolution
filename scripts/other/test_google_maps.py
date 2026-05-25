import os, requests
from dotenv import load_dotenv
load_dotenv()
key = os.environ['GOOGLE_MAPS_API_KEY']
url = 'https://maps.googleapis.com/maps/api/distancematrix/json'
params = {
    'origins': '10 Rue de la Paix, Paris',
    'destinations': '1362 Av. des Platanes, 34970 Lattes',
    'mode': 'walking',
    'units': 'metric',
    'key': key
}
r = requests.get(url, params=params)
print(r.json()['status'])
print(r.json()['rows'][0]['elements'][0])