project('enigma2-live555', 'cpp',
  version: '0.1.0',
  default_options: ['cpp_std=c++11', 'warning_level=2'])

glib_dep = dependency('glib-2.0')
gio_dep = dependency('gio-2.0')
gst_dep = dependency('gstreamer-1.0')
gst_app_dep = dependency('gstreamer-app-1.0')
openssl_dep = dependency('openssl')
thread_dep = dependency('threads')

live555_libdir = get_option('live555-libdir')
live555_include_root = get_option('live555-includedir')
if live555_libdir != '' and live555_include_root != ''
  live555_deps = [declare_dependency(
    compile_args: [
      '-I' + live555_include_root,
      '-I' + (live555_include_root / 'liveMedia'),
      '-I' + (live555_include_root / 'groupsock'),
      '-I' + (live555_include_root / 'BasicUsageEnvironment'),
      '-I' + (live555_include_root / 'UsageEnvironment'),
    ],
    link_args: [
      '-L' + live555_libdir,
      '-Wl,--start-group',
      '-lliveMedia',
      '-lgroupsock',
      '-lBasicUsageEnvironment',
      '-lUsageEnvironment',
      '-lssl',
      '-lcrypto',
      '-Wl,--end-group',
    ])]
else
  live555_deps = [dependency('live555')]
endif

executable('enigma2-live555',
  'src/main.cpp',
  dependencies: [glib_dep, gio_dep, gst_dep, gst_app_dep] + live555_deps + [openssl_dep, thread_dep],
  install: true)

install_data('data/enigma2-live555.conf',
  install_dir: get_option('sysconfdir') / 'dbus-1/system.d')
install_data('data/enigma2-live555',
  install_dir: get_option('sysconfdir') / 'init.d',
  install_mode: 'rwxr-xr-x')
