"""[TV4] Load test API gợi ý (tuần 9): locust -f benchmarks/locustfile.py --host http://<api>
Quan sát HPA: kubectl -n serving get hpa shoppulse-api -w
"""
import random

from locust import HttpUser, between, task

USER_IDS = list(range(500_000_000, 500_050_000))


class Shopper(HttpUser):
    wait_time = between(0.05, 0.3)

    @task(6)
    def recommendations(self):
        self.client.get(f"/v1/recommendations/{random.choice(USER_IDS)}?k=10",
                        name="/v1/recommendations/[user_id]")

    @task(3)
    def trending(self):
        self.client.get("/v1/trending?k=20")

    @task(1)
    def also_viewed(self):
        self.client.get(f"/v1/products/{random.randint(1_000_000, 1_010_000)}/also-viewed",
                        name="/v1/products/[id]/also-viewed")
