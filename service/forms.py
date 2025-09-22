from django.contrib.auth.forms import UserCreationForm, UserChangeForm
from .models import User          # ← your custom user model


class UserCreateForm(UserCreationForm):
    class Meta(UserCreationForm.Meta):
        model = User              # or auth.get_user_model()
        fields = ("username", "email", "first_name", "last_name", "expiry")       # plus any others you want to ask for


class UserUpdateForm(UserChangeForm):
    class Meta:
        model = User
        fields = ("username", "email", "first_name", "last_name", "is_active", "is_staff", "is_superuser", "groups", "user_permissions", "expiry")
