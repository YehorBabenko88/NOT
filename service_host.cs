using System;
using System.Diagnostics;
using System.IO;
using System.ServiceProcess;
using System.Threading;
public class NotHost : ServiceBase {
    private Process child;
    private Thread worker;
    private volatile bool stopping;
    private readonly string root = AppDomain.CurrentDomain.BaseDirectory;
    private string flag;
    public NotHost(){ ServiceName="NOTPaper"; CanStop=true; CanShutdown=true; }
    public static void Main(){ ServiceBase.Run(new NotHost()); }
    protected override void OnStart(string[] args){
        stopping=false;
        flag=Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),"NOTPaper","stop.flag");
        File.Delete(flag);
        worker=new Thread(RunChild); worker.IsBackground=true; worker.Start();
    }
    private void RunChild(){
        try{
            var info=new ProcessStartInfo(Path.Combine(root,".venv","Scripts","python.exe"),"-u not_service.py");
            info.WorkingDirectory=root; info.UseShellExecute=false; info.CreateNoWindow=true;
            info.EnvironmentVariables["NOT_CONFIG"]=Path.Combine(Path.GetDirectoryName(flag),"config.json");
            info.EnvironmentVariables["NOT_STOP"]=flag;
            child=Process.Start(info);
            child.WaitForExit();
            if(!stopping) Environment.Exit(1);
        }catch{ if(!stopping) Environment.Exit(1); }
    }
    protected override void OnStop(){
        stopping=true; File.WriteAllText(flag,"stop");
        if(worker!=null && !worker.Join(15000)){
            if(child!=null && !child.HasExited) child.Kill();
            worker.Join(3000);
        }
    }
    protected override void OnShutdown(){ OnStop(); }
}
