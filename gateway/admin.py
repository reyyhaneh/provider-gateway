from django.contrib import admin

from .models import RequestRecord


@admin.register(RequestRecord)
class RequestRecordAdmin(admin.ModelAdmin):
    list_display = ("request_id", "created_at", "provider", "status_code", "duration_ms")
    list_filter = ("provider", "status_code")
    search_fields = ("request_id", "upstream_request_id")
    readonly_fields = tuple(field.name for field in RequestRecord._meta.fields)

    def has_add_permission(self, request):
        return False

    def has_change_permission(self, request, obj=None):
        return False

    def has_delete_permission(self, request, obj=None):
        return False
