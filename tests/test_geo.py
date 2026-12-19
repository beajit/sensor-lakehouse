import pytest
from common.geo import geohash_bbox, geohash_encode, haversine_m


def test_known_geohash():
    # Reference value from the original geohash specification example
    assert geohash_encode(57.64911, 10.40744, 11) == "u4pruydqqvj"


@pytest.mark.parametrize("lat,lon", [(None, 8.8), (53.0, None), (91.0, 0.0), (0.0, 181.0)])
def test_invalid_input_returns_none(lat, lon):
    assert geohash_encode(lat, lon) is None


@pytest.mark.parametrize("lat,lon", [(53.0793, 8.8017), (-33.8688, 151.2093), (0.0, 0.0)])
def test_bbox_contains_point(lat, lon):
    lat_min, lat_max, lon_min, lon_max = geohash_bbox(geohash_encode(lat, lon, 7))
    assert lat_min <= lat <= lat_max
    assert lon_min <= lon <= lon_max


def test_prefix_property():
    full = geohash_encode(53.0793, 8.8017, 9)
    assert geohash_encode(53.0793, 8.8017, 5) == full[:5]


def test_haversine_bremen_hamburg():
    # Bremen Hbf -> Hamburg Hbf is roughly 95 km as the crow flies
    d = haversine_m(53.0831, 8.8133, 53.5528, 10.0067)
    assert 90_000 < d < 100_000
