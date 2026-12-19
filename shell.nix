{ pkgs ? import <nixpkgs> {} }:

pkgs.mkShell {
  nativeBuildInputs = with pkgs; [
    pkg-config
  ];

  buildInputs = with pkgs; [
    openssl
  ];

  packages = with pkgs; [
    flamegraph
    rustup
    clippy
    rust-analyzer
    direnv
    docker
  ];

  shellHook = ''
    export OPENSSL_NO_VENDOR=1
    export PS1="[chapar-0.1.0] \w \\$ "
  '';
}
