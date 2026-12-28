"""Static checks for the two-file YaJarvis Agent release convention. Python 3.9+."""
import argparse, hashlib, json, pathlib, stat, struct, zipfile
def require(ok, reason):
    if not ok:
        raise SystemExit("FAIL: "+reason)
def check(path,arch):
    require(path.stat().st_size<=24*1024**2,"archive size")
    with zipfile.ZipFile(path) as z:
        require(sorted(z.namelist())==["plugin","plugin.json"],"unexpected or duplicate files")
        require(sum(i.file_size for i in z.infolist())<=48*1024**2,"unpacked size")
        require(all(not stat.S_ISLNK(i.external_attr>>16) for i in z.infolist()),"symlink")
        mode=z.getinfo("plugin").external_attr>>16
        require(stat.S_ISREG(mode) and mode & stat.S_IXUSR,"plugin is not an executable file")
        require(z.testzip() is None,"bad CRC")
        m=json.loads(z.read("plugin.json"))
        require(m.get("kind")=="rust" and m.get("api")==2 and m.get("main")=="plugin","manifest")
        require(m.get("arch")==arch and m.get("id") and m.get("version"),"arch, id or version")
        for field in m.get("settings",[]):
            if field.get("key")=="bridge_token":
                require(field.get("type")=="password","bridge_token must be password")
            if field.get("type")=="password":
                require(not field.get("default"),"password default")
        with z.open("plugin") as f:
            h=f.read(64)
        cls,machine={"arm64":(2,183),"armv7":(1,40)}[arch]
        require(len(h)>=52 and h[:4]==b"\x7fELF" and h[4]==cls and h[5]==1,"ELF header")
        require(struct.unpack_from("<H",h,18)[0]==machine,"ELF machine")
        print("STRUCTURE_OK",m["id"],m["version"],arch,hashlib.sha256(path.read_bytes()).hexdigest())
if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("zip",type=pathlib.Path)
    ap.add_argument("arch",choices=["arm64","armv7"])
    a=ap.parse_args()
    check(a.zip,a.arch)
