import threading

from adp_pipeline import create_app
from adp_pipeline.services.auth_kerb import KerbAuth

if __name__ == '__main__':
    kerb_auth = KerbAuth()
    # Start thread to generate kinit kerberos ticket
    kinit_thread = threading.Thread(target=kerb_auth.manage_krb_ticket, daemon=True)
    kinit_thread.start()
    # Start Flask app
    adp_pipeline_app = create_app()
    adp_pipeline_app.run()
