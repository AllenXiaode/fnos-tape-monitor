from __future__ import annotations
from support import APP_DIR
import contextlib
import hashlib
import http.client
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest import mock
from urllib.parse import urlsplit
import tape_settings
import tape_label
import tape_monitor as m

class InstallationSettingsTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);self.root=Path(self.temp.name)
        self.values={'public_base_url':'https://tapes.example.org:8443','max_file_bytes':2*1024**2}

    def test_defaults_saved_override_and_recreated_reader(self):
        defaults={'default_url':'http://192.168.1.10:19096','default_limit':64*1024**2}
        self.assertEqual(tape_settings.effective_settings(self.root,**defaults)['source'],'environment')
        tape_settings.save_settings(self.root,self.values)
        self.assertEqual(tape_settings.effective_settings(Path(str(self.root)),**defaults)['public_base_url'],self.values['public_base_url'])
        self.assertEqual(tape_settings.file_limit(self.root,123),2*1024**2)
        self.assertEqual((self.root/tape_settings.SETTINGS_NAME).stat().st_mode&0o777,0o600)

    def test_invalid_values_leave_previous_configuration_intact(self):
        tape_settings.save_settings(self.root,self.values);before=(self.root/tape_settings.SETTINGS_NAME).read_bytes()
        for value in ['javascript:alert(1)','https://a/b','https://user:pass@a','http://0.0.0.0','https://a?x=1','https://a#x','https://a\\evil','https://a\nb','https://a:0','https://-a.test']:
            with self.subTest(value=value),self.assertRaises(ValueError): tape_settings.save_settings(self.root,{**self.values,'public_base_url':value})
        for value in [True,0,-1,1.5,'5',2**53]:
            with self.subTest(value=value),self.assertRaises(ValueError): tape_settings.save_settings(self.root,{**self.values,'max_file_bytes':value})
        self.assertEqual((self.root/tape_settings.SETTINGS_NAME).read_bytes(),before)

    def test_qr_destination_changes_without_rotating_share_token(self):
        first=tape_label.public_catalog_url('TAPE001',self.root)
        tape_settings.save_settings(self.root,self.values)
        second=tape_label.public_catalog_url('TAPE001',self.root)
        self.assertEqual(urlsplit(first).path,urlsplit(second).path)
        self.assertTrue(second.startswith('https://tapes.example.org:8443/catalog/TAPE001/'))
        self.assertTrue(tape_label.public_catalog_token_valid('TAPE001',second.rsplit('/',1)[1],self.root))

    def test_invalid_persistent_settings_fail_closed(self):
        tape_settings.save_settings(self.root,self.values);path=self.root/tape_settings.SETTINGS_NAME
        path.chmod(0o644)
        with self.assertRaises(RuntimeError): tape_settings.file_limit(self.root,999)
        path.unlink();outside=self.root/'outside';outside.write_text('{}');path.symlink_to(outside)
        with self.assertRaises(OSError): tape_settings.file_limit(self.root,999)

    def test_http_save_effective_limits_and_bad_origin(self):
        patches=mock.patch.multiple(m,CHECKSUM_DIR=self.root,STAGING_MAX_FILE_BYTES=64*1024**2)
        with patches,mock.patch.object(m,'tape_start_lock',contextlib.nullcontext),mock.patch.object(m,'staging_operation_lock',contextlib.nullcontext),mock.patch.object(m,'_ensure_no_conflicting_tape_job'):
            server=m.RestrictedThreadingHTTPServer(('127.0.0.1',0),m.Handler)
            thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
            try:
                origin=f'http://127.0.0.1:{server.server_port}'
                def request(method,path,body=None,origin_value=origin,headers=None):
                    c=http.client.HTTPConnection('127.0.0.1',server.server_port,timeout=5)
                    h={'Content-Type':'application/json',**(headers or {})}
                    if origin_value is not None:h['Origin']=origin_value
                    c.request(method,path,json.dumps(body) if isinstance(body,dict) else body,headers=h)
                    r=c.getresponse();status=r.status;data=json.loads(r.read());c.close();return status,data
                m.REGISTER_RATE_ATTEMPTS.clear()
                code,data=request('POST','/api/installation/settings',self.values);self.assertEqual(code,200,data)
                code,data=request('GET','/api/installation/settings');self.assertEqual(data['max_file_bytes'],2*1024**2)
                code,data=request('PUT','/api/staging/upload?path=too-big.bin',headers={'Content-Type':'application/octet-stream','Content-Length':str(2*1024**2+1)});self.assertEqual(code,413,data)
                code,data=request('POST','/api/installation/settings',{**self.values,'max_file_bytes':9},origin_value='http://evil.example');self.assertEqual(code,403,data)
                self.assertEqual(m.staging_max_file_bytes(),2*1024**2)
            finally: server.shutdown();server.server_close();thread.join()

    def test_label_permission_error_returns_json_not_connection_reset(self):
        with mock.patch.object(tape_label,'catalog_label_snapshot',side_effect=PermissionError('公开目录分享密钥权限必须为 0600')):
            server=m.RestrictedThreadingHTTPServer(('127.0.0.1',0),m.Handler)
            thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
            try:
                c=http.client.HTTPConnection('127.0.0.1',server.server_port,timeout=5);c.request('GET','/api/tape/label');r=c.getresponse()
                self.assertEqual(r.status,409);self.assertIn('0600',json.loads(r.read())['error']);c.close()
            finally:server.shutdown();server.server_close();thread.join()

    def test_folder_preflight_uses_saved_limit(self):
        tape_settings.save_settings(self.root,{**self.values,'max_file_bytes':2})
        source=self.root/'source';folder=source/'batch';folder.mkdir(parents=True);(folder/'file.bin').write_bytes(b'abc')
        with mock.patch.multiple(m,CHECKSUM_DIR=self.root,STAGING_MAX_FILE_BYTES=999,IMPORT_ROOTS=(source,),APP_DIR=self.root/'app',STAGING_DIR=self.root/'stage',TAPE_MOUNT_DIR=self.root/'tape'):
            with self.assertRaisesRegex(RuntimeError,'2 字节'): m.folder_import_preflight(str(folder))


class FirstRunSettingsTests(unittest.TestCase):
    def setUp(self):
        self.stack=contextlib.ExitStack();self.addCleanup(self.stack.close)
        self.root=Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(mock.patch.multiple(m,CHECKSUM_DIR=self.root,WEB_DIR=APP_DIR/'web',HTML_PATH=APP_DIR/'web/index.html'))
        self.stack.enter_context(mock.patch.object(m,'tape_start_lock',contextlib.nullcontext))
        self.stack.enter_context(mock.patch.object(m,'staging_operation_lock',contextlib.nullcontext))
        self.stack.enter_context(mock.patch.object(m,'_ensure_no_conflicting_tape_job'))
        self.server=m.RestrictedThreadingHTTPServer(('127.0.0.1',0),m.Handler)
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
        self.addCleanup(self.stop)
        self.values={'public_base_url':'http://192.168.1.10:19096','max_file_bytes':1024,'site_name':'我的磁带库 <Archive>'}
        m.REGISTER_RATE_ATTEMPTS.clear()

    def stop(self):
        self.server.shutdown();self.server.server_close();self.thread.join()

    def request(self,method,path,data=None):
        conn=http.client.HTTPConnection('127.0.0.1',self.server.server_port,timeout=5)
        conn.request(method,path,json.dumps(data) if data is not None else None,headers={'Origin':f'http://127.0.0.1:{self.server.server_port}','Content-Type':'application/json'})
        response=conn.getresponse();result=(response.status,dict(response.getheaders()),response.read());conn.close();return result

    def test_first_run_complete_then_persistent_settings_route(self):
        code,h,_=self.request('GET','/');self.assertEqual((code,h['Location']),(303,'/setup'))
        code,h,body=self.request('GET','/setup');self.assertEqual(code,200);self.assertIn('欢迎，先完成首次配置',body.decode());self.assertNotIn('id="page-tape"',body.decode())
        self.assertEqual(self.request('GET','/settings.js')[0],200)
        code,_,body=self.request('POST','/api/installation/settings',self.values);self.assertEqual(code,200);self.assertFalse(json.loads(body)['setup_required'])
        self.assertEqual(self.request('GET','/')[0],200)
        code,h,_=self.request('GET','/setup');self.assertEqual((code,h['Location']),(303,'/#settings'))
        self.assertEqual(m.installation_settings_snapshot()['site_name'],self.values['site_name'])
        tape_settings.save_settings(self.root,{'public_base_url':self.values['public_base_url'],'max_file_bytes':2048})
        self.assertEqual(m.installation_settings_snapshot()['site_name'],self.values['site_name'])

    def test_invalid_name_does_not_complete_setup(self):
        for name in ['', ' '*5, 'a'*81, 'bad\nname', 123]:
            code,_,_=self.request('POST','/api/installation/settings',{**self.values,'site_name':name});self.assertEqual(code,400)
        self.assertTrue(m.installation_settings_snapshot()['setup_required'])
        self.assertFalse((self.root/tape_settings.SETTINGS_NAME).exists())

    def test_existing_two_field_configuration_is_already_configured(self):
        path=self.root/tape_settings.SETTINGS_NAME
        path.write_text(json.dumps({tape_settings.URL_KEY:'http://192.168.1.10:19096',tape_settings.LIMIT_KEY:2048}));path.chmod(0o600)
        before=path.read_bytes();snapshot=m.installation_settings_snapshot()
        self.assertFalse(snapshot['setup_required']);self.assertEqual(snapshot['site_name'],tape_settings.default_site_name());self.assertEqual(path.read_bytes(),before)
        self.assertEqual(self.request('GET','/')[0],200)
