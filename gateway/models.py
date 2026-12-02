import uuid

from django.db import models


class RequestRecord(models.Model):
    request_id = models.UUIDField(default=uuid.uuid4, unique=True, editable=False)
    created_at = models.DateTimeField(auto_now_add=True, db_index=True)
    provider = models.CharField(max_length=32, blank=True)
    status_code = models.PositiveSmallIntegerField()
    upstream_status_code = models.PositiveSmallIntegerField(null=True, blank=True)
    upstream_request_id = models.CharField(max_length=128, blank=True)
    duration_ms = models.PositiveIntegerField()
    request_bytes = models.PositiveIntegerField()
    response_bytes = models.PositiveIntegerField(default=0)
    error = models.CharField(max_length=255, blank=True)

    def __str__(self):
        return f"{self.request_id} ({self.status_code})"
