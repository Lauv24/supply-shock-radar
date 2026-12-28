"""Sign in to Databricks with the official SDK. It opens the browser once; the sign-in is then remembered."""
import os

from databricks.sdk import WorkspaceClient

HOST = os.environ.get("DATABRICKS_HOST") or open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "host.txt")).read().strip()


def client():
    return WorkspaceClient(host=HOST, auth_type="external-browser")


if __name__ == "__main__":
    w = client()
    print("signed in as", w.current_user.me().user_name)
    print("catalogs:", [c.name for c in w.catalogs.list()])
