
SELECT COUNT(*) AS total_trips FROM fact_trips;

SELECT * FROM fact_trips
LIMIT 5;

SELECT * FROM fact_trips 
WHERE passenger_count = 0;

SELECT dropoff_zone, COUNT(*) AS trips FROM fact_trips
GROUP BY dropoff_zone
ORDER BY trips DESC
LIMIT 10;

SELECT pickup_zone, COUNT(*) AS trips
FROM fact_trips
GROUP BY pickup_zone
ORDER BY trips DESC
LIMIT 10;
