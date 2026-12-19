<?php

declare(strict_types=1);

// Private-tracker rig torrent registration. Mounted into the ptr-unit3d-web
// image at app/Console/Commands/Ptr; ptr-rig runs it once per smoke through
// `compose run unit3d-web php artisan ptr:register-torrent ...`.
//
// It follows TorrentController::store for an uploader in a trusted group
// (ptr:seed puts ptr-seeder in the seeded "uploader" group), minus the HTTP
// form validation, images, keywords, metadata scrapers and chat messages:
//   - the can_upload gate;
//   - TorrentTools::normalizeTorrent (whitelisted keys, info.source,
//     info.private = 1, a random info.entropy, so the infohash is UNIT3D's,
//     not the generated file's);
//   - the normalised file on the torrent-files disk;
//   - Torrent::create (status pending) and the TorrentFile rows;
//   - Unit3dAnnounce::addTorrent;
//   - the trusted-uploader branch (group is_trusted, no mod-queue opt-in):
//     TorrentHelper::approveHelper, which approves the torrent and sends
//     UNIT3D-Announce the approved torrent again.
// Each role's .torrent is then written the way TorrentDownloadController
// serves a download: the stored file with `announce` set to the role's
// announce URL (which carries its passkey) and the torrent link as comment.
//
// The site's config ships announce.external_tracker.is_enabled = false;
// the command enables it for its own run so Unit3dAnnounce talks to
// TRACKER_HOST:TRACKER_PORT with TRACKER_KEY (web.env.rig).

namespace App\Console\Commands\Ptr;

use App\Helpers\Bencode;
use App\Helpers\TorrentHelper;
use App\Helpers\TorrentTools;
use App\Models\Category;
use App\Models\Torrent;
use App\Models\TorrentFile;
use App\Models\Type;
use App\Models\User;
use App\Services\Unit3dAnnounce;
use Illuminate\Console\Command;
use Illuminate\Http\UploadedFile;
use Illuminate\Support\Facades\Auth;
use Illuminate\Support\Facades\Storage;

class PtrRegisterTorrent extends Command
{
    protected $signature = 'ptr:register-torrent
        {file : the generated .torrent}
        {--uploader= : username of the uploading user}
        {--out= : directory for the per-role .torrent files and registered.json}
        {--announce=* : role=announce-url, one per role}';

    protected $description = 'Private-tracker rig: upload a .torrent the way UNIT3D does and write per-role downloads';

    public function handle(): int
    {
        config(['announce.external_tracker.is_enabled' => true]);

        $uploader = User::query()->where('username', '=', (string) $this->option('uploader'))->firstOrFail();
        // approveHelper records auth()->id() as the moderator; in a trusted
        // upload that is the uploader's own request.
        Auth::setUser($uploader);

        if (!($uploader->can_upload ?? $uploader->group->can_upload)) {
            $this->error('uploader '.$uploader->username.' may not upload');

            return self::FAILURE;
        }

        if (!$uploader->group->is_trusted) {
            $this->error('uploader '.$uploader->username.' is in group '.$uploader->group->slug.', which is not trusted: UNIT3D would hold the upload for moderation');

            return self::FAILURE;
        }

        $path = (string) $this->argument('file');
        $decodedTorrent = TorrentTools::normalizeTorrent(new UploadedFile($path, basename($path), 'application/x-bittorrent', null, true));
        $meta = Bencode::get_meta($decodedTorrent);

        $fileName = uniqid('', true).'.torrent';
        Storage::disk('torrent-files')->put($fileName, Bencode::bencode($decodedTorrent));

        $torrent = Torrent::create([
            'name'         => 'ptr rig synthetic payload',
            'description'  => 'Synthetic deterministic payload for the private-tracker rig.',
            'mediainfo'    => null,
            'info_hash'    => Bencode::get_infohash($decodedTorrent),
            'file_name'    => $fileName,
            'num_file'     => $meta['count'],
            'folder'       => Bencode::get_name($decodedTorrent),
            'size'         => $meta['size'],
            'nfo'          => '',
            'user_id'      => $uploader->id,
            'moderated_at' => now(),
            'moderated_by' => User::SYSTEM_USER_ID,
            'category_id'  => Category::query()->orderBy('id')->firstOrFail()->id,
            'type_id'      => Type::query()->orderBy('id')->firstOrFail()->id,
            'anon'         => false,
        ]);
        $torrent->refresh();

        $files = TorrentTools::getTorrentFiles($decodedTorrent);

        foreach ($files as &$file) {
            $file['torrent_id'] = $torrent->id;
        }

        unset($file);

        foreach (collect($files)->chunk(intdiv(65_000, 3)) as $chunk) {
            TorrentFile::insert($chunk->toArray());
        }

        if (!Unit3dAnnounce::addTorrent($torrent)) {
            $this->error('UNIT3D-Announce refused PUT torrents for id '.$torrent->id);

            return self::FAILURE;
        }

        $pending = $torrent->status->value;
        TorrentHelper::approveHelper($torrent->id);
        $torrent->refresh();

        $out = rtrim((string) $this->option('out'), '/');

        if (!is_dir($out) && !mkdir($out, 0o777, true) && !is_dir($out)) {
            $this->error('cannot create '.$out);

            return self::FAILURE;
        }

        $stored = Bencode::bdecode(Storage::disk('torrent-files')->get($torrent->file_name));
        $written = [];

        foreach ((array) $this->option('announce') as $pair) {
            [$role, $url] = array_pad(explode('=', (string) $pair, 2), 2, '');

            if ($role === '' || $url === '') {
                $this->error('--announce wants role=url, got '.$pair);

                return self::FAILURE;
            }

            $dict = $stored;
            $dict['announce'] = $url;

            if (config('torrent.comment')) {
                $dict['comment'] = config('torrent.comment').'. '.route('torrents.show', ['id' => $torrent->id]);
            } else {
                $dict['comment'] = route('torrents.show', ['id' => $torrent->id]);
            }

            file_put_contents($out.'/'.$role.'.torrent', Bencode::bencode($dict));
            $written[$role] = $role.'.torrent';
        }

        $result = [
            'id'        => $torrent->id,
            'info_hash' => bin2hex($torrent->info_hash),
            'status'    => $torrent->status->value,
            'status_before_approval' => $pending,
            'uploader_group' => $uploader->group->slug,
            'file_name' => $torrent->file_name,
            'torrents'  => $written,
        ];
        file_put_contents($out.'/registered.json', json_encode($result, JSON_PRETTY_PRINT)."\n");
        $this->line(\sprintf('ptr-torrent id=%d info_hash=%s status=%d', $torrent->id, $result['info_hash'], $result['status']));

        return self::SUCCESS;
    }
}
