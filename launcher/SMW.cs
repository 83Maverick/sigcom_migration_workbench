// SMW.exe - tiny windowless launcher. Starts smw_app.pyw (next to this exe) with pythonw, no console window.
using System;
using System.Diagnostics;
using System.IO;
using System.Windows.Forms;

static class SmwLauncher
{
    [STAThread]
    static void Main()
    {
        string here = AppDomain.CurrentDomain.BaseDirectory;
        string py = Path.Combine(here, ".venv", "Scripts", "pythonw.exe");
        if (!File.Exists(py)) py = "pythonw.exe";
        var psi = new ProcessStartInfo(py, "\"" + Path.Combine(here, "smw_app.pyw") + "\"")
        {
            WorkingDirectory = here, UseShellExecute = false, CreateNoWindow = true
        };
        try { Process.Start(psi); }
        catch (Exception ex) { MessageBox.Show("Could not start SMW: " + ex.Message, "SMW"); }
    }
}
