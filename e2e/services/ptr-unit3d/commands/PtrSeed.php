<?php

declare(strict_types=1);

// Private-tracker rig seed, run by services/ptr-unit3d/entrypoint.sh after
// UNIT3D's own migrations and seeders. Mounted into the ptr-unit3d-web image
// at app/Console/Commands/Ptr, where the console kernel's load() finds it.

namespace App\Console\Commands\Ptr;

use App\Models\Group;
use App\Models\User;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Hash;

class PtrSeed extends Command
{
    protected $signature = 'ptr:seed';

    protected $description = 'Private-tracker rig: register the rig users the way UNIT3D does, with fixed synthetic passkeys';

    /**
     * One user per rig role, created the way UNIT3D registers a member
     * (App\Actions\Fortify\CreateNewUser::create, minus the HTTP form
     * validation): the configured starting upload and download, the
     * "validating" group, and the passkey, rsskey and email-update history
     * rows. The one deliberate difference is the passkey itself: it comes
     * from web.env.rig (PTR_PASSKEY_*) instead of md5(random_bytes(60)), so
     * ptr-rig can announce with it.
     *
     * Each user is then verified the way UNIT3D's VerifyEmailResponse
     * (App\Providers\FortifyServiceProvider) does it: email verified,
     * can_download set, validating -> "user".
     *
     * ptr-seeder is the uploader. UNIT3D approves an upload at once only
     * for a trusted group (TorrentController::store), so a staff member
     * moves ptr-seeder to the seeded "uploader" group (is_trusted,
     * can_upload). UNIT3D-Announce leaves a peer's own user out of the peer
     * list it returns, so the seeder and the leecher are different users.
     */
    public function handle(): int
    {
        $validating = Group::query()->where('slug', '=', 'validating')->soleValue('id');
        $member = Group::query()->where('slug', '=', 'user')->soleValue('id');
        $uploader = Group::query()->where('slug', '=', 'uploader')->soleValue('id');

        foreach (['seeder', 'leecher', 'client', 'leecher2'] as $role) {
            $passkey = (string) env('PTR_PASSKEY_'.strtoupper($role), '');

            if (\strlen($passkey) !== 32) {
                $this->error('PTR_PASSKEY_'.strtoupper($role).' must be 32 characters');

                return self::FAILURE;
            }

            // CreateNewUser::create
            $user = User::create([
                'username'   => 'ptr-'.$role,
                'email'      => 'ptr-'.$role.'@ptr.test',
                'password'   => Hash::make((string) env('PTR_USER_PASSWORD', 'Ptr-rig-Pass-2026')),
                'passkey'    => $passkey,
                'rsskey'     => md5('ptr-rss-'.$role),
                'uploaded'   => config('other.default_upload'),
                'downloaded' => config('other.default_download'),
                'group_id'   => $validating,
            ]);
            $user->passkeys()->create(['content' => $user->passkey]);
            $user->rsskeys()->create(['content' => $user->rsskey]);
            $user->emailUpdates()->create();

            // VerifyEmailResponse
            $user->markEmailAsVerified();
            $user->can_download = true;
            $user->group_id = $member;
            $user->save();

            // Staff promotion of the uploading user to a trusted group.
            if ($role === 'seeder') {
                $user->group_id = $uploader;
                $user->save();
            }

            $user->refresh()->load('group');
            $this->line(\sprintf('ptr-user role=%s id=%d group=%s trusted=%d can_upload=%d', $role, $user->id, $user->group->slug, (int) $user->group->is_trusted, (int) ($user->can_upload ?? $user->group->can_upload)));
        }

        return self::SUCCESS;
    }
}
