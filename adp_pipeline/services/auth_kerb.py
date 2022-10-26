import os
import subprocess
import time


class KerbAuth(object):
    """

    """
    def __init__(self):
        """

        """
        self.kinit_location = os.environ.get("KINIT_LOCATION".lower(), "/usr/bin/kinit")
        self.keytab_file = os.environ.get('KEYTAB_FILE')
        self.keytab_principle = os.environ.get('KEYTAB_PRINCIPLE')
        self.keytab_refresh = int(os.environ.get("KRB_REFRESH_TIME", "28800"))

    def manage_krb_ticket(self):
        """
        Calls the private method to generate the kerberos ticket via a kinit keytab file then sleeps for 8 hours. This
        lines up with the time frame that a kerberos ticket is valid for. This ensures that the use of any services that
        need kerberos authentication is continuously available so there is no disruption.

        This method does not return so is best called from an asynchronous thread.

        :return: No return. continues process.
        """

        while True:
            self._generate_krb_ticket()
            time.sleep(self.keytab_refresh)

    def _generate_krb_ticket(self):
        """
        Generate a kerberos ticket. Method is called every 8 hours to re-generate a new ticket

        :return:
        """
        print("Generating kerberos ticket.")

        kinit_args = [f"{self.kinit_location}", '-kt', f"{self.keytab_file}", f"{self.keytab_principle}"]
        kinit_cp = subprocess.Popen(kinit_args)
        kinit_cp.wait()
        if kinit_cp.returncode == 0:
            print("Kerberos ticket successfully generated")
        else:
            print("Kerberos ticket could not be created, RC=%s", kinit_cp.returncode)
        return
