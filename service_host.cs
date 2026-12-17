using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.InteropServices;
using System.ServiceProcess;
using System.Threading;
public class NotHost : ServiceBase {
    private Process child;
    private Thread worker;
    private volatile bool stopping;
    private readonly string root = AppDomain.CurrentDomain.BaseDirectory;
    private string flag;
    private IntPtr job;
    [StructLayout(LayoutKind.Sequential)] struct Basic {
        public long PerProcessUserTimeLimit,PerJobUserTimeLimit;
        public uint LimitFlags;
        public UIntPtr MinimumWorkingSetSize,MaximumWorkingSetSize;
        public uint ActiveProcessLimit;
        public UIntPtr Affinity;
        public uint PriorityClass,SchedulingClass;
    }
    [StructLayout(LayoutKind.Sequential)] struct Io {
        public ulong ReadOperationCount,WriteOperationCount,OtherOperationCount,ReadTransferCount,WriteTransferCount,OtherTransferCount;
    }
    [StructLayout(LayoutKind.Sequential)] struct Extended {
        public Basic BasicLimitInformation;
        public Io IoInfo;
        public UIntPtr ProcessMemoryLimit,JobMemoryLimit,PeakProcessMemoryUsed,PeakJobMemoryUsed;
    }
    [DllImport("kernel32.dll",CharSet=CharSet.Unicode,SetLastError=true)] static extern IntPtr CreateJobObject(IntPtr attributes,string name);
    [DllImport("kernel32.dll",SetLastError=true)] static extern bool SetInformationJobObject(IntPtr handle,int infoClass,ref Extended info,uint length);
    [DllImport("kernel32.dll",SetLastError=true)] static extern bool AssignProcessToJobObject(IntPtr handle,IntPtr process);
    [DllImport("kernel32.dll",SetLastError=true)] static extern bool CloseHandle(IntPtr handle);
    public NotHost(){ ServiceName="NOTPaper"; CanStop=true; CanShutdown=true; }
    public static void Main(){ ServiceBase.Run(new NotHost()); }
    protected override void OnStart(string[] args){
        stopping=false;
        flag=Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),"NOTPaper","stop.flag");
        File.Delete(flag);
        File.Delete(Path.Combine(Path.GetDirectoryName(flag),"heartbeat"));
        worker=new Thread(RunChild); worker.IsBackground=true; worker.Start();
    }
    private void RunChild(){
        try{
            job=CreateJobObject(IntPtr.Zero,null);
            var limits=new Extended();
            limits.BasicLimitInformation.LimitFlags=0x2000; // KILL_ON_JOB_CLOSE
            if(job==IntPtr.Zero || !SetInformationJobObject(job,9,ref limits,(uint)Marshal.SizeOf(typeof(Extended)))) throw new InvalidOperationException("Job setup failed");
            var info=new ProcessStartInfo(Path.Combine(root,".venv","Scripts","python.exe"),"-u not_service.py");
            info.WorkingDirectory=root; info.UseShellExecute=false; info.CreateNoWindow=true;
            info.EnvironmentVariables["NOT_CONFIG"]=Path.Combine(Path.GetDirectoryName(flag),"config.json");
            info.EnvironmentVariables["NOT_STOP"]=flag;
            child=Process.Start(info);
            if(!AssignProcessToJobObject(job,child.Handle)){child.Kill();throw new InvalidOperationException("Job assignment failed");}
            var started=DateTime.UtcNow;
            var heartbeat=Path.Combine(Path.GetDirectoryName(flag),"heartbeat");
            while(!child.WaitForExit(5000)){
                if(stopping)continue;
                var last=File.Exists(heartbeat)?File.GetLastWriteTimeUtc(heartbeat):started;
                if((DateTime.UtcNow-last).TotalSeconds>240){child.Kill();break;}
            }
            if(!stopping) Environment.Exit(1);
        }catch{ if(!stopping) Environment.Exit(1); }
        finally{if(job!=IntPtr.Zero){CloseHandle(job);job=IntPtr.Zero;}}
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
