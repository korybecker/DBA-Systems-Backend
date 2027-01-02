# backend/scripts/phase5f_rehearsal_proxy.pl
#
# Stateless loopback-forwarder for the isolated Phase 5F rehearsal database.
# The PostgreSQL container itself stays on an internal-only Docker network with
# no outbound route; this tiny proxy container bridges the host's loopback port
# to the database container. It holds no credentials and stores no data.

use strict;
use warnings;
use IO::Socket::INET;

$SIG{CHLD} = 'IGNORE';

my $upstream_host = $ENV{REHEARSAL_UPSTREAM_HOST} || 'dba_prod_rehearsal_test';
my $upstream_port = $ENV{REHEARSAL_UPSTREAM_PORT} || 5432;
my $listen_port = $ENV{REHEARSAL_LISTEN_PORT} || 5432;

my $server = IO::Socket::INET->new(
    LocalAddr => '0.0.0.0',
    LocalPort => $listen_port,
    Proto     => 'tcp',
    Listen    => 64,
    ReuseAddr => 1,
) or die "listen failed: $!\n";

while (my $client = $server->accept()) {
    my $pid = fork();
    next unless defined $pid;
    if ($pid) {
        close($client);
        next;
    }
    close($server);
    my $upstream = IO::Socket::INET->new(
        PeerAddr => $upstream_host,
        PeerPort => $upstream_port,
        Proto    => 'tcp',
        Timeout  => 10,
    );
    if (!$upstream) {
        close($client);
        exit 1;
    }
    $client->autoflush(1);
    $upstream->autoflush(1);
    my $rin = '';
    vec($rin, fileno($client), 1) = 1;
    vec($rin, fileno($upstream), 1) = 1;
    while (1) {
        my $rout = $rin;
        my $ready = select($rout, undef, undef, undef);
        last if $ready <= 0;
        if (vec($rout, fileno($client), 1)) {
            my $data = '';
            my $read = sysread($client, $data, 65536);
            last unless defined($read) && $read > 0;
            my $offset = 0;
            while ($offset < length($data)) {
                my $written = syswrite($upstream, $data, length($data) - $offset, $offset);
                last unless defined($written);
                $offset += $written;
            }
            last if $offset < length($data);
        }
        if (vec($rout, fileno($upstream), 1)) {
            my $data = '';
            my $read = sysread($upstream, $data, 65536);
            last unless defined($read) && $read > 0;
            my $offset = 0;
            while ($offset < length($data)) {
                my $written = syswrite($client, $data, length($data) - $offset, $offset);
                last unless defined($written);
                $offset += $written;
            }
            last if $offset < length($data);
        }
    }
    close($client);
    close($upstream);
    exit 0;
}
