import threading

from kpi_pipeline import create_app
from kpi_pipeline.services.auth_kerb import KerbAuth

if __name__ == '__main__':
    kerb_auth = KerbAuth()
    # Start thread to generate kinit kerberos ticket
    kinit_thread = threading.Thread(target=kerb_auth.manage_krb_ticket, daemon=True)
    kinit_thread.start()
    # Start Flask app
    kpi_pipeline_app = create_app()
    kpi_pipeline_app.run()
